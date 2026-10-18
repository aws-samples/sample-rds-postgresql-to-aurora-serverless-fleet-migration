"""
Dispatch a batch of tenant migrations by starting child Step Functions executions.
Updates DynamoDB status to 'running' for each dispatched tenant.
All executions run in the same account (no cross-account needed).
"""
import os
import json
import boto3
from datetime import datetime, timezone


FLEET_TABLE = os.environ['FLEET_TABLE_NAME']
TENANT_SM_ARN = os.environ['TENANT_STATE_MACHINE_ARN']

_sf_client = None


def _get_sf_client(target_region):
    """Get a Step Functions client for the target region."""
    global _sf_client
    if _sf_client is None:
        _sf_client = boto3.client('stepfunctions', region_name=target_region)
    return _sf_client


def lambda_handler(event, context):
    batch = event['batch']
    target_region = event['targetRegion']
    tier_num = event['tierNum']
    batch_index = event.get('batchIndex', 0)
    dry_run = event.get('dryRun', False)

    batch_id = f"{target_region}#T{tier_num}#B{batch_index}"
    now = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(FLEET_TABLE)

    executions = []
    skipped = 0

    for tenant in batch:
        cluster_id = tenant['clusterId']
        exec_name = f"{cluster_id}-{now}"
        if len(exec_name) > 80:
            exec_name = exec_name[:80]

        if dry_run:
            table.update_item(
                Key={'clusterId': cluster_id},
                UpdateExpression='SET #s = :s, batchId = :bid, scheduledAt = :ts',
                ExpressionAttributeNames={'#s': 'status'},
                ExpressionAttributeValues={
                    ':s': 'skipped',
                    ':bid': batch_id,
                    ':ts': now,
                },
            )
            skipped += 1
            continue

        child_input = {
            'clusterId': cluster_id,
            'region': tenant['region'],
            'sourceInstanceId': tenant.get('sourceInstanceId', cluster_id),
            'sourceInstanceArn': tenant.get('sourceInstanceArn', ''),
            'targetEngineVersion': tenant.get('targetEngineVersion', '15.13'),
            'minACU': int(tenant.get('minACU', 2)),
            'maxACU': int(tenant.get('maxACU', 8)),
            'subnetGroupName': tenant.get('subnetGroupName', 'aurora-subnet-group'),
            'securityGroupIds': tenant.get('securityGroupIds', []),
            'healthCheckUrl': tenant.get('healthCheckUrl', ''),
            'ssmParameterName': tenant.get('ssmParameterName', f'/aurora/{cluster_id}/db-endpoint'),
            'autoApprove': tenant.get('autoApprove', False),
            'tier': tier_num,
            'rollbackPlan': tenant.get('rollbackPlan', 'KEEP_RDS'),
            'multiAZ': tenant.get('multiAZ', False),
            'maintenanceWindow': tenant.get('maintenanceWindow', '02:00-06:00'),
        }

        try:
            sf = _get_sf_client(target_region)
            resp = sf.start_execution(
                stateMachineArn=TENANT_SM_ARN,
                name=exec_name,
                input=json.dumps(child_input),
            )
            execution_arn = resp['executionArn']
        except sf.exceptions.ExecutionAlreadyExists:
            execution_arn = f"arn:aws:states:{target_region}:{context.invoked_function_arn.split(':')[4]}:execution:aurora-rds-to-aurora-migration:{exec_name}"

        table.update_item(
            Key={'clusterId': cluster_id},
            UpdateExpression='SET #s = :s, executionArn = :ea, startedAt = :ts, batchId = :bid',
            ExpressionAttributeNames={'#s': 'status'},
            ExpressionAttributeValues={
                ':s': 'running',
                ':ea': execution_arn,
                ':ts': now,
                ':bid': batch_id,
            },
        )

        executions.append({
            'clusterId': cluster_id,
            'executionArn': execution_arn,
        })

    return {
        'batchId': batch_id,
        'dispatched': len(executions),
        'skipped': skipped,
        'executions': executions,
    }
