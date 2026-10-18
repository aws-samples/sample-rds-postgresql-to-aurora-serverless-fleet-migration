"""
Step 9: Rollback - Revert Application to Original RDS Endpoint
Triggered when health check fails within the rollback window.
"""
import boto3
import time


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    source_instance_id = event['sourceInstanceId']

    ssm = boto3.client('ssm', region_name=region)
    rds = boto3.client('rds', region_name=region)

    param_name = event.get('ssmParameterName', f'/aurora/{cluster_id}/db-endpoint')
    original_param = f'{param_name}-original'

    # Get original RDS endpoint
    try:
        resp = ssm.get_parameter(Name=original_param)
        original_endpoint = resp['Parameter']['Value']
    except ssm.exceptions.ParameterNotFound:
        # Fallback: get from RDS directly
        try:
            resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
            original_endpoint = resp['DBInstances'][0]['Endpoint']['Address']
        except Exception as e:
            return {
                'status': 'error',
                'message': f'Cannot find original RDS endpoint: {str(e)}. Manual rollback required.',
            }

    # Verify RDS is still running
    try:
        resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
        rds_status = resp['DBInstances'][0]['DBInstanceStatus']
        if rds_status != 'available':
            return {
                'status': 'error',
                'message': f'RDS instance {source_instance_id} is {rds_status}, not available. Cannot rollback automatically.',
            }
    except rds.exceptions.DBInstanceNotFoundFault:
        return {
            'status': 'error',
            'message': f'RDS instance {source_instance_id} not found. It may have been deleted. Use Plan 3 (snapshot restore).',
        }

    # Revert endpoint to RDS
    ssm.put_parameter(
        Name=param_name,
        Value=original_endpoint,
        Type='String',
        Overwrite=True,
        Description=f'ROLLBACK: Reverted to RDS endpoint at {time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}',
    )

    # Record rollback event
    ssm.put_parameter(
        Name=f'/aurora/{cluster_id}/migration-rollback-time',
        Value=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        Type='String',
        Overwrite=True,
    )

    return {
        'status': 'rolled_back',
        'clusterId': cluster_id,
        'revertedTo': original_endpoint,
        'rdsInstanceId': source_instance_id,
        'rdsStatus': rds_status,
        'rollbackTime': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'message': f'ROLLBACK COMPLETE: App endpoint reverted to RDS ({original_endpoint}). Aurora cluster still exists for investigation.',
        'nextSteps': [
            'Investigate why health check failed on Aurora',
            'Check application logs for errors',
            'Aurora cluster is still running - can retry migration after fixing the issue',
            f'RDS instance {source_instance_id} is now receiving traffic again',
        ],
    }
