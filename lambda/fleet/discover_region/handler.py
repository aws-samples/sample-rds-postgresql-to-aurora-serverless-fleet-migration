"""
Fleet Controller Step 0: Discover Region
Scans the target region for all RDS PostgreSQL instances, auto-classifies them,
and seeds/updates the DynamoDB fleet manifest. Also ensures SSM parameters exist.

Runs as the first step in the Fleet Controller before LoadManifest.
"""
import os
import json
import boto3
from decimal import Decimal

FLEET_TABLE = os.environ['FLEET_TABLE_NAME']
MIN_PG_VERSION = 14

INSTANCE_ACU_MAP = {
    'db.t3.micro':    {'minACU': 0.5, 'maxACU': 4},
    'db.t3.small':    {'minACU': 1,   'maxACU': 8},
    'db.t3.medium':   {'minACU': 2,   'maxACU': 12},
    'db.t4g.micro':   {'minACU': 0.5, 'maxACU': 4},
    'db.t4g.small':   {'minACU': 1,   'maxACU': 8},
    'db.t4g.medium':  {'minACU': 2,   'maxACU': 12},
    'db.r5.large':    {'minACU': 4,   'maxACU': 24},
    'db.r5.xlarge':   {'minACU': 8,   'maxACU': 32},
    'db.r5.2xlarge':  {'minACU': 16,  'maxACU': 64},
    'db.r6g.large':   {'minACU': 4,   'maxACU': 24},
    'db.r6g.xlarge':  {'minACU': 8,   'maxACU': 32},
    'db.r6g.2xlarge': {'minACU': 16,  'maxACU': 64},
    'db.m5.large':    {'minACU': 4,   'maxACU': 16},
    'db.m5.xlarge':   {'minACU': 8,   'maxACU': 32},
    'db.m6g.large':   {'minACU': 4,   'maxACU': 16},
    'db.m6g.xlarge':  {'minACU': 8,   'maxACU': 32},
}
DEFAULT_ACU = {'minACU': 2, 'maxACU': 16}


def get_acu_sizing(instance_class):
    return INSTANCE_ACU_MAP.get(instance_class, DEFAULT_ACU)


def assign_tier(instance, tags_dict):
    instance_class = instance['DBInstanceClass']
    multi_az = instance.get('MultiAZ', False)
    instance_id = instance['DBInstanceIdentifier'].lower()
    env_tag = tags_dict.get('Environment', '').lower()

    if any(kw in instance_id for kw in ['staging', 'stg', 'dev', 'test', 'sandbox', 'demo', 'canary']):
        return 1
    if env_tag in ('staging', 'development', 'dev', 'test', 'sandbox'):
        return 1
    if instance_class in ('db.r5.xlarge', 'db.r5.2xlarge', 'db.r6g.xlarge', 'db.r6g.2xlarge'):
        return 4
    if multi_az and instance_class not in ('db.t3.micro', 'db.t3.small', 'db.t4g.micro', 'db.t4g.small'):
        return 4
    if instance_class in ('db.t3.micro', 'db.t3.small', 'db.t4g.micro', 'db.t4g.small'):
        return 2
    return 3


def lambda_handler(event, context):
    target_region = event['targetRegion']
    skip_discovery = event.get('skipDiscovery', False)
    force_auto_approve = event.get('forceAutoApprove', False)

    if skip_discovery:
        return {
            'status': 'skipped',
            'reason': 'skipDiscovery=true',
            'targetRegion': target_region,
        }

    rds = boto3.client('rds', region_name=target_region)
    ssm = boto3.client('ssm', region_name=target_region)
    sts = boto3.client('sts')
    account_id = sts.get_caller_identity()['Account']

    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(FLEET_TABLE)

    # Scan for all RDS PostgreSQL instances
    discovered = []
    skipped = []
    needs_upgrade = []
    versions = {}

    paginator = rds.get_paginator('describe_db_instances')
    for page in paginator.paginate(Filters=[{'Name': 'engine', 'Values': ['postgres']}]):
        for instance in page['DBInstances']:
            instance_id = instance['DBInstanceIdentifier']

            # Skip instances part of a cluster (already Aurora)
            if instance.get('DBClusterIdentifier'):
                skipped.append({'id': instance_id, 'reason': 'part of Aurora cluster'})
                continue

            # Skip unavailable instances
            if instance['DBInstanceStatus'] != 'available':
                skipped.append({'id': instance_id, 'reason': f'status: {instance["DBInstanceStatus"]}'})
                continue

            engine_version = instance['EngineVersion']
            major_version = int(engine_version.split('.')[0])

            # Track versions
            ver_key = f'{major_version}.x'
            versions[ver_key] = versions.get(ver_key, 0) + 1

            # Check PG version
            if major_version < MIN_PG_VERSION:
                needs_upgrade.append({'id': instance_id, 'version': engine_version})
                continue

            # Get tags
            try:
                tag_resp = rds.list_tags_for_resource(ResourceName=instance['DBInstanceArn'])
                tags_dict = {t['Key']: t['Value'] for t in tag_resp.get('TagList', [])}
            except Exception:
                tags_dict = {}

            # Classify
            acu = get_acu_sizing(instance['DBInstanceClass'])
            tier = assign_tier(instance, tags_dict)
            multi_az = instance.get('MultiAZ', False)
            subnet_group = instance.get('DBSubnetGroup', {}).get('DBSubnetGroupName', '')
            security_groups = [sg['VpcSecurityGroupId'] for sg in instance.get('VpcSecurityGroups', [])]

            manifest_entry = {
                'clusterId': instance_id,
                'region': target_region,
                'accountId': account_id,
                'tier': tier,
                'sourceInstanceId': instance_id,
                'sourceInstanceArn': instance['DBInstanceArn'],
                'targetEngineVersion': engine_version,
                'minACU': acu['minACU'],
                'maxACU': acu['maxACU'],
                'subnetGroupName': subnet_group,
                'securityGroupIds': security_groups,
                'healthCheckUrl': '',
                'ssmParameterName': f'/aurora/{instance_id}/db-endpoint',
                'autoApprove': True if force_auto_approve else (tier == 1),
                'multiAZ': multi_az,
                'rollbackPlan': 'DMS_REVERSE' if tier == 4 else 'KEEP_RDS',
                'maintenanceWindow': '02:00-06:00',
                'status': 'pending',
            }

            discovered.append(manifest_entry)

            # Ensure SSM parameter exists
            param_name = f'/aurora/{instance_id}/db-endpoint'
            try:
                ssm.get_parameter(Name=param_name)
            except ssm.exceptions.ParameterNotFound:
                endpoint = instance['Endpoint']['Address']
                ssm.put_parameter(
                    Name=param_name,
                    Value=endpoint,
                    Type='String',
                    Description=f'RDS endpoint for {instance_id} (auto-created by discovery)',
                )

    # Seed/update DynamoDB (only add new entries, don't overwrite running/succeeded)
    # Preserve existing tier and status for entries already in the manifest
    new_count = 0
    updated_count = 0
    skipped_count = 0
    for entry in discovered:
        try:
            existing = table.get_item(Key={'clusterId': entry['clusterId']})
            if 'Item' in existing:
                existing_status = existing['Item'].get('status', 'pending')
                if existing_status in ('succeeded', 'running'):
                    skipped_count += 1
                    continue
                # Preserve manually-assigned tier from existing entry
                existing_tier = existing['Item'].get('tier')
                if existing_tier is not None:
                    entry['tier'] = int(existing_tier)
                # Preserve existing status (don't reset failed back to pending)
                entry['status'] = existing_status
                table.put_item(Item=_to_dynamodb(entry))
                updated_count += 1
            else:
                table.put_item(Item=_to_dynamodb(entry))
                new_count += 1
        except Exception:
            table.put_item(Item=_to_dynamodb(entry))
            new_count += 1

    return {
        'status': 'completed',
        'targetRegion': target_region,
        'discovered': len(discovered),
        'skipped': len(skipped),
        'needsUpgrade': len(needs_upgrade),
        'newInManifest': new_count,
        'updatedInManifest': updated_count,
        'versions': versions,
        'migrationReady': len(discovered),
        'upgradeRequired': [e['id'] for e in needs_upgrade],
        'tierBreakdown': {
            '1': sum(1 for e in discovered if e['tier'] == 1),
            '2': sum(1 for e in discovered if e['tier'] == 2),
            '3': sum(1 for e in discovered if e['tier'] == 3),
            '4': sum(1 for e in discovered if e['tier'] == 4),
        },
    }


def _to_dynamodb(obj):
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, float):
        return Decimal(str(obj))
    if isinstance(obj, int):
        return Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: _to_dynamodb(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_dynamodb(i) for i in obj]
    return obj
