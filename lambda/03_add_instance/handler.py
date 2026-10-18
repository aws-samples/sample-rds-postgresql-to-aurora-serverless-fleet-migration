"""
Step 3: Add db.serverless Instance to Aurora Cluster
"""
import boto3


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    rds = boto3.client('rds', region_name=region)
    instance_id = f'{aurora_cluster_id}-instance-1'

    # Check if instance already exists (idempotent)
    try:
        existing = rds.describe_db_instances(DBInstanceIdentifier=instance_id)
        if existing['DBInstances']:
            inst = existing['DBInstances'][0]
            return {
                'status': 'exists',
                'instanceId': instance_id,
                'instanceStatus': inst['DBInstanceStatus'],
                'message': 'Instance already exists (resuming)',
            }
    except rds.exceptions.DBInstanceNotFoundFault:
        pass

    # Create serverless instance
    response = rds.create_db_instance(
        DBInstanceIdentifier=instance_id,
        DBClusterIdentifier=aurora_cluster_id,
        DBInstanceClass='db.serverless',
        Engine='aurora-postgresql',
        Tags=[
            {'Key': 'Project', 'Value': 'aurora-migration'},
            {'Key': 'MigrationClusterId', 'Value': cluster_id},
        ],
    )

    return {
        'status': 'created',
        'instanceId': instance_id,
        'instanceStatus': response['DBInstance']['DBInstanceStatus'],
        'message': f'Serverless instance {instance_id} created in cluster {aurora_cluster_id}',
    }
