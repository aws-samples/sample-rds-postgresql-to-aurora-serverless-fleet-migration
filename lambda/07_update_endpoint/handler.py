"""
Step 7: Update Application Endpoint in SSM Parameter Store
Switches the application from RDS to Aurora.
"""
import boto3
import time


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    source_instance_id = event['sourceInstanceId']
    aurora_endpoint = event.get('promoteResult', {}).get('auroraEndpoint', '')
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    if not aurora_endpoint:
        # Fetch endpoint if not in event
        rds = boto3.client('rds', region_name=region)
        resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
        aurora_endpoint = resp['DBClusters'][0]['Endpoint']

    ssm = boto3.client('ssm', region_name=region)
    param_name = event.get('ssmParameterName', f'/aurora/{cluster_id}/db-endpoint')

    # Save original endpoint for rollback
    try:
        original = ssm.get_parameter(Name=param_name)
        original_endpoint = original['Parameter']['Value']
    except ssm.exceptions.ParameterNotFound:
        # Parameter doesn't exist yet - get RDS endpoint
        rds = boto3.client('rds', region_name=region)
        resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
        original_endpoint = resp['DBInstances'][0]['Endpoint']['Address']

    # Store original endpoint for rollback reference
    ssm.put_parameter(
        Name=f'{param_name}-original',
        Value=original_endpoint,
        Type='String',
        Overwrite=True,
        Description=f'Original RDS endpoint before migration (for rollback)',
    )

    # Update to Aurora endpoint
    ssm.put_parameter(
        Name=param_name,
        Value=aurora_endpoint,
        Type='String',
        Overwrite=True,
        Description=f'Aurora Serverless v2 endpoint (migrated from {source_instance_id})',
    )

    # Store cutover metadata
    ssm.put_parameter(
        Name=f'/aurora/{cluster_id}/migration-cutover-time',
        Value=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        Type='String',
        Overwrite=True,
    )

    return {
        'status': 'updated',
        'parameterName': param_name,
        'previousEndpoint': original_endpoint,
        'auroraEndpoint': aurora_endpoint,
        'auroraClusterId': aurora_cluster_id,
        'message': f'Endpoint updated: {original_endpoint} → {aurora_endpoint}',
    }
