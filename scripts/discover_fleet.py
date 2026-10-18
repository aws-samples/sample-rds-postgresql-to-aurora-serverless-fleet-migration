#!/usr/bin/env python3
"""
Discover RDS PostgreSQL instances in a region and generate fleet manifest.

Scans the target region (or all configured regions) for RDS PostgreSQL instances,
calculates ACU sizing, assigns tiers, and outputs a manifest ready for DynamoDB seeding.

Usage:
  # Scan a single region
  python3 scripts/discover_fleet.py --region us-east-2

  # Scan all production regions
  python3 scripts/discover_fleet.py --all-regions

  # Scan and immediately seed into DynamoDB
  python3 scripts/discover_fleet.py --region us-east-2 --seed

  # Dry run (print manifest without writing)
  python3 scripts/discover_fleet.py --region us-east-2 --dry-run

  # Exclude instances by name pattern
  python3 scripts/discover_fleet.py --region us-east-2 --exclude "test,sandbox"

  # Only include instances matching a pattern
  python3 scripts/discover_fleet.py --region us-east-2 --include "prod,staging"
"""
import argparse
import json
import sys
import boto3
from decimal import Decimal

PRODUCTION_REGIONS = ['us-east-1', 'us-west-2', 'eu-west-1', 'ap-southeast-2']  # EXAMPLE Regions - replace with the Regions your fleet runs in

# ACU sizing based on RDS instance class
# Formula: MinACU = max(2, ceil(typical_memory_usage / 2))
#          MaxACU = ceil(instance_RAM / 2) * 1.5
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
    """Map RDS instance class to recommended ACU min/max."""
    return INSTANCE_ACU_MAP.get(instance_class, DEFAULT_ACU)


def assign_tier(instance, tags_dict):
    """
    Assign migration tier based on instance characteristics.
    Tier 1: Staging/dev (canary)
    Tier 2: Low-traffic production (small instances)
    Tier 3: Medium-traffic production
    Tier 4: High-traffic / critical (large instances, Multi-AZ)
    """
    instance_class = instance['DBInstanceClass']
    multi_az = instance.get('MultiAZ', False)
    instance_id = instance['DBInstanceIdentifier'].lower()
    env_tag = tags_dict.get('Environment', '').lower()

    # Staging/dev → Tier 1
    if any(kw in instance_id for kw in ['staging', 'stg', 'dev', 'test', 'sandbox', 'demo']):
        return 1
    if env_tag in ('staging', 'development', 'dev', 'test', 'sandbox'):
        return 1

    # Large instances or Multi-AZ → Tier 4 (critical)
    if instance_class in ('db.r5.xlarge', 'db.r5.2xlarge', 'db.r6g.xlarge', 'db.r6g.2xlarge'):
        return 4
    if multi_az and instance_class not in ('db.t3.micro', 'db.t3.small', 'db.t4g.micro', 'db.t4g.small'):
        return 4

    # Small instances → Tier 2
    if instance_class in ('db.t3.micro', 'db.t3.small', 'db.t4g.micro', 'db.t4g.small'):
        return 2

    # Everything else → Tier 3
    return 3


def determine_rollback_plan(tier, multi_az):
    """Critical tenants (Tier 4) get DMS reverse replication."""
    if tier == 4:
        return 'DMS_REVERSE'
    return 'KEEP_RDS'


def discover_region(region, account_id, include_patterns=None, exclude_patterns=None):
    """Discover all RDS PostgreSQL instances in a region."""
    rds = boto3.client('rds', region_name=region)
    instances = []

    paginator = rds.get_paginator('describe_db_instances')
    for page in paginator.paginate(
        Filters=[{'Name': 'engine', 'Values': ['postgres']}]
    ):
        for instance in page['DBInstances']:
            instance_id = instance['DBInstanceIdentifier']

            # Apply include filter
            if include_patterns:
                if not any(p in instance_id for p in include_patterns):
                    continue

            # Apply exclude filter
            if exclude_patterns:
                if any(p in instance_id for p in exclude_patterns):
                    continue

            # Skip instances that are already Aurora replicas or part of a cluster
            if instance.get('DBClusterIdentifier'):
                continue

            # Skip instances not in 'available' state
            if instance['DBInstanceStatus'] != 'available':
                print(f"  SKIP {instance_id} (status: {instance['DBInstanceStatus']})", file=sys.stderr)
                continue

            # Get tags
            try:
                tag_resp = rds.list_tags_for_resource(ResourceName=instance['DBInstanceArn'])
                tags_dict = {t['Key']: t['Value'] for t in tag_resp.get('TagList', [])}
            except Exception:
                tags_dict = {}

            # Check PG version >= 14
            engine_version = instance['EngineVersion']
            major_version = int(engine_version.split('.')[0])
            if major_version < 14:
                print(f"  WARN {instance_id}: PG {engine_version} < 14 (needs upgrade first)", file=sys.stderr)

            # Calculate sizing and tier
            acu = get_acu_sizing(instance['DBInstanceClass'])
            tier = assign_tier(instance, tags_dict)
            multi_az = instance.get('MultiAZ', False)

            # Get subnet group and security groups
            subnet_group = instance.get('DBSubnetGroup', {}).get('DBSubnetGroupName', '')
            security_groups = [sg['VpcSecurityGroupId'] for sg in instance.get('VpcSecurityGroups', [])]

            manifest_entry = {
                'clusterId': instance_id,
                'region': region,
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
                'autoApprove': tier == 1,
                'multiAZ': multi_az,
                'rollbackPlan': determine_rollback_plan(tier, multi_az),
                'maintenanceWindow': '02:00-06:00',
                'status': 'pending',
                # Metadata (not used by pipeline, useful for review)
                '_instanceClass': instance['DBInstanceClass'],
                '_engineVersion': engine_version,
                '_allocatedStorage': instance.get('AllocatedStorage', 0),
                '_backupRetention': instance.get('BackupRetentionPeriod', 0),
            }

            instances.append(manifest_entry)

    return instances


def seed_dynamodb(manifest, table_name, region):
    """Write manifest entries to DynamoDB fleet table."""
    dynamodb = boto3.resource('dynamodb', region_name=region)
    table = dynamodb.Table(table_name)

    def to_dynamodb(obj):
        if isinstance(obj, float):
            return Decimal(str(obj))
        if isinstance(obj, int):
            return Decimal(str(obj))
        if isinstance(obj, dict):
            return {k: to_dynamodb(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [to_dynamodb(i) for i in obj]
        return obj

    with table.batch_writer() as batch:
        for entry in manifest:
            # Remove metadata fields (prefixed with _) before writing
            item = {k: v for k, v in entry.items() if not k.startswith('_')}
            batch.put_item(Item=to_dynamodb(item))

    print(f"\nSeeded {len(manifest)} entries into {table_name}")


def print_summary(manifest):
    """Print a summary of discovered instances by tier."""
    tiers = {}
    for entry in manifest:
        tier = entry['tier']
        tiers.setdefault(tier, []).append(entry)

    print("\n" + "=" * 80)
    print(f"  FLEET DISCOVERY SUMMARY - {len(manifest)} RDS PostgreSQL instances found")
    print("=" * 80)

    # Version breakdown and readiness
    versions = {}
    ready_count = 0
    upgrade_needed = []
    for entry in manifest:
        ver = entry['_engineVersion']
        major = int(ver.split('.')[0])
        major_key = f"PG {major}.x"
        versions.setdefault(major_key, []).append(entry)
        if major >= 14:
            ready_count += 1
        else:
            upgrade_needed.append(entry)

    print("\n  PostgreSQL Versions:")
    for ver_key in sorted(versions.keys(), reverse=True):
        count = len(versions[ver_key])
        major = int(ver_key.split()[1].split('.')[0])
        status = "ready" if major >= 14 else "UPGRADE REQUIRED"
        marker = "" if major >= 14 else " ⚠"
        print(f"    {ver_key}:  {count:>3} instances ({status}){marker}")

    print(f"\n  Migration Ready: {ready_count} / {len(manifest)} ({100*ready_count//len(manifest) if manifest else 0}%)")
    if upgrade_needed:
        print(f"  Needs Upgrade:   {len(upgrade_needed)} / {len(manifest)} ({100*len(upgrade_needed)//len(manifest)}%)")
        for e in upgrade_needed:
            print(f"    ⚠ {e['clusterId']} (PG {e['_engineVersion']}) - upgrade to PG 14+ before migration")

    # Tier breakdown
    print("\n" + "-" * 80)
    for tier_num in sorted(tiers.keys()):
        entries = tiers[tier_num]
        print(f"\n  Tier {tier_num} ({len(entries)} instances):")
        for e in sorted(entries, key=lambda x: x['clusterId']):
            rollback = "DMS" if e['rollbackPlan'] == 'DMS_REVERSE' else "RDS"
            az = "Multi-AZ" if e['multiAZ'] else "Single"
            print(f"    {e['clusterId']:30s} | {e['_instanceClass']:16s} | "
                  f"ACU {e['minACU']}-{e['maxACU']:>3} | {az:8s} | {rollback} | {e['region']}")

    print("\n" + "-" * 80)
    print(f"  Tier 1 (canary):   {len(tiers.get(1, []))} instances (autoApprove=true)")
    print(f"  Tier 2 (low):      {len(tiers.get(2, []))} instances")
    print(f"  Tier 3 (medium):   {len(tiers.get(3, []))} instances")
    print(f"  Tier 4 (critical): {len(tiers.get(4, []))} instances (DMS reverse)")
    print(f"  TOTAL:             {len(manifest)} instances")
    print("=" * 80)


def main():
    parser = argparse.ArgumentParser(
        description='Discover RDS PostgreSQL instances and generate fleet manifest'
    )
    parser.add_argument('--region', help='Target region to scan')
    parser.add_argument('--all-regions', action='store_true',
                        help='Scan all production regions')
    parser.add_argument('--seed', action='store_true',
                        help='Seed discovered instances into DynamoDB fleet table')
    parser.add_argument('--dry-run', action='store_true',
                        help='Print manifest JSON without writing anywhere')
    parser.add_argument('--table', default='aurora-fleet-manifest',
                        help='DynamoDB table name (default: aurora-fleet-manifest)')
    parser.add_argument('--dynamo-region', default='us-west-2',
                        help='Region where DynamoDB table lives (default: us-west-2)')
    parser.add_argument('--output', help='Write manifest JSON to file')
    parser.add_argument('--include', help='Comma-separated patterns to include (e.g. "prod,staging")')
    parser.add_argument('--exclude', help='Comma-separated patterns to exclude (e.g. "test,sandbox,sim")')
    args = parser.parse_args()

    if not args.region and not args.all_regions:
        parser.error("Specify --region or --all-regions")

    include_patterns = args.include.split(',') if args.include else None
    exclude_patterns = args.exclude.split(',') if args.exclude else None

    # Get current account ID
    sts = boto3.client('sts')
    account_id = sts.get_caller_identity()['Account']

    regions = PRODUCTION_REGIONS if args.all_regions else [args.region]
    full_manifest = []

    for region in regions:
        print(f"\nScanning {region}...", file=sys.stderr)
        instances = discover_region(region, account_id, include_patterns, exclude_patterns)
        print(f"  Found {len(instances)} PostgreSQL instances in {region}", file=sys.stderr)
        full_manifest.extend(instances)

    if not full_manifest:
        print("\nNo RDS PostgreSQL instances found matching criteria.", file=sys.stderr)
        sys.exit(0)

    # Print summary
    print_summary(full_manifest)

    # Output manifest JSON (without _ metadata fields for clean output)
    clean_manifest = [{k: v for k, v in e.items() if not k.startswith('_')} for e in full_manifest]

    if args.output:
        with open(args.output, 'w') as f:
            json.dump(clean_manifest, f, indent=2, default=str)
        print(f"\nManifest written to: {args.output}")

    if args.dry_run:
        print("\n--- MANIFEST JSON ---")
        print(json.dumps(clean_manifest, indent=2, default=str))

    if args.seed:
        seed_dynamodb(full_manifest, args.table, args.dynamo_region)

    if not args.output and not args.dry_run and not args.seed:
        print("\nUse --output FILE, --dry-run, or --seed to save results.")
        print("Example: python3 scripts/discover_fleet.py --region us-east-2 --output manifest-us-east-2.json")


if __name__ == '__main__':
    main()
