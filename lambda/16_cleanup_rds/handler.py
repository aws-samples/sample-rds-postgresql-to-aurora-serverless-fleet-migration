"""
Cleanup: Delete original RDS instance after rollback window expires.
Triggered by EventBridge scheduled rule at Day 7 or Day 14.
Takes a final snapshot before deletion.
"""
import boto3
import time


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    source_instance_id = event['sourceInstanceId']

    rds = boto3.client('rds', region_name=region)
    ssm = boto3.client('ssm', region_name=region)

    # Safety check: confirm current endpoint points to Aurora (not RDS)
    param_name = f'/aurora/{cluster_id}/db-endpoint'
    try:
        resp = ssm.get_parameter(Name=param_name)
        current_endpoint = resp['Parameter']['Value']
    except ssm.exceptions.ParameterNotFound:
        return {
            'status': 'error',
            'message': f'SSM parameter {param_name} not found. Cannot confirm migration state.',
        }

    # If endpoint still points to RDS, do NOT delete
    try:
        rds_resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
        rds_endpoint = rds_resp['DBInstances'][0]['Endpoint']['Address']
    except rds.exceptions.DBInstanceNotFoundFault:
        return {
            'status': 'already_deleted',
            'message': f'RDS instance {source_instance_id} already deleted.',
        }

    if current_endpoint == rds_endpoint:
        return {
            'status': 'aborted',
            'message': 'SAFETY CHECK FAILED: SSM endpoint still points to RDS. Migration may have been rolled back. Skipping deletion.',
            'currentEndpoint': current_endpoint,
            'rdsEndpoint': rds_endpoint,
        }

    # Check for rollback marker
    try:
        ssm.get_parameter(Name=f'/aurora/{cluster_id}/migration-rollback-time')
        return {
            'status': 'aborted',
            'message': 'Rollback marker found. RDS instance preserved for investigation.',
        }
    except ssm.exceptions.ParameterNotFound:
        pass

    # Take final snapshot
    snapshot_id = f'{source_instance_id}-final-{int(time.time())}'
    try:
        rds.create_db_snapshot(
            DBSnapshotIdentifier=snapshot_id,
            DBInstanceIdentifier=source_instance_id,
        )

        # Wait for snapshot to complete
        waiter = rds.get_waiter('db_snapshot_available')
        waiter.wait(
            DBSnapshotIdentifier=snapshot_id,
            WaiterConfig={'Delay': 30, 'MaxAttempts': 40},
        )
    except Exception as e:
        return {
            'status': 'error',
            'message': f'Failed to create final snapshot: {str(e)}. RDS instance NOT deleted.',
        }

    # Delete RDS instance (skip final snapshot since we just took one)
    try:
        rds.delete_db_instance(
            DBInstanceIdentifier=source_instance_id,
            SkipFinalSnapshot=True,
            DeleteAutomatedBackups=False,
        )
    except Exception as e:
        return {
            'status': 'error',
            'message': f'Failed to delete RDS instance: {str(e)}',
            'snapshotId': snapshot_id,
        }

    # Record cleanup
    ssm.put_parameter(
        Name=f'/aurora/{cluster_id}/migration-cleanup-time',
        Value=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        Type='String',
        Overwrite=True,
    )

    return {
        'status': 'deleted',
        'clusterId': cluster_id,
        'deletedInstance': source_instance_id,
        'finalSnapshotId': snapshot_id,
        'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'message': f'RDS instance {source_instance_id} deleted. Snapshot: {snapshot_id}',
    }
