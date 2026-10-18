"""
Migrate custom RDS parameter group settings to an Aurora-compatible parameter group.
Must run before replica creation so the Aurora cluster uses correct parameters.
"""
import boto3

AURORA_PARAM_FAMILY = 'aurora-postgresql16'

SKIP_PARAMS = {
    'rds.logical_replication',
    'rds.allowed_extensions',
    'rds.force_ssl',
    'rds.restrict_password_commands',
}


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    source_instance_id = event['sourceInstanceId']

    rds = boto3.client('rds', region_name=region)
    aurora_param_group_name = f'{cluster_id}-aurora-params'

    # Check if already created (idempotent)
    try:
        rds.describe_db_cluster_parameter_groups(
            DBClusterParameterGroupName=aurora_param_group_name
        )
        return {
            'status': 'exists',
            'parameterGroupName': aurora_param_group_name,
            'message': 'Aurora parameter group already exists (resuming)',
        }
    except rds.exceptions.DBParameterGroupNotFoundFault:
        pass

    # Get source instance's parameter group
    resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
    instance = resp['DBInstances'][0]
    source_pg_name = instance['DBParameterGroups'][0]['DBParameterGroupName']

    # Get non-default parameters from source
    paginator = rds.get_paginator('describe_db_parameters')
    custom_params = []
    for page in paginator.paginate(DBParameterGroupName=source_pg_name):
        for param in page['Parameters']:
            if (
                param.get('Source') == 'user'
                and param.get('ParameterName') not in SKIP_PARAMS
                and param.get('ParameterValue') is not None
            ):
                custom_params.append({
                    'ParameterName': param['ParameterName'],
                    'ParameterValue': param['ParameterValue'],
                    'ApplyMethod': param.get('ApplyMethod', 'pending-reboot'),
                })

    # Create Aurora cluster parameter group
    rds.create_db_cluster_parameter_group(
        DBClusterParameterGroupName=aurora_param_group_name,
        DBParameterGroupFamily=AURORA_PARAM_FAMILY,
        Description=f'Migrated from {source_pg_name} for {cluster_id}',
        Tags=[
            {'Key': 'Project', 'Value': 'aurora-migration'},
            {'Key': 'SourceParameterGroup', 'Value': source_pg_name},
            {'Key': 'MigrationClusterId', 'Value': cluster_id},
        ],
    )

    # Apply custom parameters in batches of 20
    if custom_params:
        for i in range(0, len(custom_params), 20):
            batch = custom_params[i:i + 20]
            rds.modify_db_cluster_parameter_group(
                DBClusterParameterGroupName=aurora_param_group_name,
                Parameters=batch,
            )

    return {
        'status': 'created',
        'parameterGroupName': aurora_param_group_name,
        'sourceParameterGroup': source_pg_name,
        'customParametersApplied': len(custom_params),
        'parameters': [p['ParameterName'] for p in custom_params],
    }
