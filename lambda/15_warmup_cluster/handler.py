"""
Warm up Aurora Serverless v2 cluster before routing production traffic.
Fires representative queries to scale ACUs up from minimum before endpoint switch.
"""
import boto3
import json
import psycopg2
import time
from datetime import datetime, timezone, timedelta


WARMUP_QUERIES = [
    "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'",
    "SELECT pg_database_size(current_database())",
    "SELECT count(*) FROM information_schema.columns",
    "ANALYZE",
]

TARGET_ACU_THRESHOLD = 2.0
WARMUP_CHECK_INTERVAL = 15
WARMUP_MAX_WAIT = 120


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')
    min_acu = event.get('minACU', 0.5)

    rds = boto3.client('rds', region_name=region)
    cloudwatch = boto3.client('cloudwatch', region_name=region)

    # Get Aurora endpoint
    resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
    aurora_endpoint = resp['DBClusters'][0]['Endpoint']

    # Get credentials
    secrets = boto3.client('secretsmanager', region_name=region)
    creds = json.loads(
        secrets.get_secret_value(SecretId=f'/aurora/{cluster_id}/db-credentials')['SecretString']
    )

    # Run warmup queries (retry connection - Aurora may still be settling)
    conn = None
    for attempt in range(10):
        try:
            conn = psycopg2.connect(
                host=aurora_endpoint,
                dbname='appdb',
                user=creds['username'],
                password=creds['password'],
                sslmode='require',
                connect_timeout=10,
            )
            break
        except psycopg2.OperationalError:
            if attempt < 9:
                time.sleep(10)
                continue
            raise
    conn.autocommit = True

    queries_run = 0
    with conn.cursor() as cur:
        for query in WARMUP_QUERIES:
            try:
                cur.execute(query)
                queries_run += 1
            except Exception:
                pass
    conn.close()

    # Wait for ACUs to scale up
    target_acu = max(TARGET_ACU_THRESHOLD, min_acu * 2)
    current_acu = 0
    waited = 0

    while waited < WARMUP_MAX_WAIT:
        try:
            now = datetime.now(timezone.utc)
            cw_resp = cloudwatch.get_metric_statistics(
                Namespace='AWS/RDS',
                MetricName='ServerlessDatabaseCapacity',
                Dimensions=[{'Name': 'DBClusterIdentifier', 'Value': aurora_cluster_id}],
                StartTime=now - timedelta(seconds=60),
                EndTime=now,
                Period=60,
                Statistics=['Average'],
            )
            if cw_resp['Datapoints']:
                current_acu = cw_resp['Datapoints'][-1]['Average']
                if current_acu >= target_acu:
                    break
        except Exception:
            pass

        time.sleep(WARMUP_CHECK_INTERVAL)
        waited += WARMUP_CHECK_INTERVAL

    return {
        'status': 'warmed_up',
        'clusterId': cluster_id,
        'auroraClusterId': aurora_cluster_id,
        'queriesRun': queries_run,
        'currentACU': current_acu,
        'targetACU': target_acu,
        'waitedSeconds': waited,
        'message': f'Cluster warmed to {current_acu} ACU (target: {target_acu})',
    }
