"""
Step 8: Post-Cutover Health Check
Validates Aurora cluster is healthy after endpoint switch.
Since Lambdas run in a private VPC without internet access,
HTTP health checks are skipped - rely on RDS metrics.
"""
import boto3
import time
from datetime import datetime, timezone, timedelta


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    rds = boto3.client('rds', region_name=region)
    cloudwatch = boto3.client('cloudwatch', region_name=region)
    checks = []
    passed = True

    # Check 1: Aurora cluster status
    try:
        resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
        cluster = resp['DBClusters'][0]
        if cluster['Status'] == 'available':
            checks.append({'check': 'aurora_status', 'result': 'PASS'})
        else:
            checks.append({'check': 'aurora_status', 'result': 'FAIL', 'detail': cluster['Status']})
            passed = False
    except Exception as e:
        checks.append({'check': 'aurora_status', 'result': 'FAIL', 'detail': str(e)})
        passed = False

    # Check 2: Instance status
    instance_id = f'{aurora_cluster_id}-instance-1'
    try:
        inst_resp = rds.describe_db_instances(DBInstanceIdentifier=instance_id)
        inst = inst_resp['DBInstances'][0]
        if inst['DBInstanceStatus'] == 'available':
            checks.append({'check': 'instance_status', 'result': 'PASS'})
        else:
            checks.append({'check': 'instance_status', 'result': 'FAIL', 'detail': inst['DBInstanceStatus']})
            passed = False
    except Exception as e:
        checks.append({'check': 'instance_status', 'result': 'FAIL', 'detail': str(e)})
        passed = False

    # Check 3: Database connections (should be > 0 if app reconnected)
    try:
        now = datetime.now(timezone.utc)
        cw_resp = cloudwatch.get_metric_statistics(
            Namespace='AWS/RDS',
            MetricName='DatabaseConnections',
            Dimensions=[{'Name': 'DBClusterIdentifier', 'Value': aurora_cluster_id}],
            StartTime=now - timedelta(seconds=300),
            EndTime=now,
            Period=60,
            Statistics=['Average'],
        )
        if cw_resp['Datapoints']:
            connections = max(dp['Average'] for dp in cw_resp['Datapoints'])
            if connections > 0:
                checks.append({'check': 'connections', 'result': 'PASS', 'detail': f'{int(connections)} connections'})
            else:
                checks.append({'check': 'connections', 'result': 'WARN', 'detail': '0 connections - app may not have reconnected yet'})
        else:
            checks.append({'check': 'connections', 'result': 'WARN', 'detail': 'No metrics yet (too early)'})
    except Exception as e:
        checks.append({'check': 'connections', 'result': 'WARN', 'detail': str(e)})

    # Check 4: ACU utilization (verify serverless is scaling)
    try:
        now = datetime.now(timezone.utc)
        cw_resp = cloudwatch.get_metric_statistics(
            Namespace='AWS/RDS',
            MetricName='ServerlessDatabaseCapacity',
            Dimensions=[{'Name': 'DBClusterIdentifier', 'Value': aurora_cluster_id}],
            StartTime=now - timedelta(seconds=300),
            EndTime=now,
            Period=60,
            Statistics=['Average'],
        )
        if cw_resp['Datapoints']:
            acu = max(dp['Average'] for dp in cw_resp['Datapoints'])
            checks.append({'check': 'acu_active', 'result': 'PASS', 'detail': f'{acu} ACU'})
        else:
            checks.append({'check': 'acu_active', 'result': 'WARN', 'detail': 'No ACU metrics yet'})
    except Exception as e:
        checks.append({'check': 'acu_active', 'result': 'WARN', 'detail': str(e)})

    return {
        'passed': passed,
        'checks': checks,
        'clusterId': cluster_id,
        'auroraClusterId': aurora_cluster_id,
        'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
    }
