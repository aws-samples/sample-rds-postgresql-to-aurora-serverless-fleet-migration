"""
Step 17: Final WAL/LSN gate before promotion.

Confirms the Aurora read replica has replayed up to the source RDS instance's
current WAL position before cutover. Runs AFTER connections are drained, so the
source write position is stable and the replica should converge to zero lag.

The gate passes only when (source_lsn - replica_replay_lsn) <= LSN_LAG_THRESHOLD_BYTES.
Defaults: threshold 0 bytes (fully caught up), poll every 10s up to 5 minutes.

Scope note: the Aurora cluster is a read replica of the RDS source, so it is in
recovery and pg_last_wal_replay_lsn() returns its replay position. If a given
topology does not expose that function, gate on the AuroraReplicaLag CloudWatch
metric instead.
"""
import os
import json
import time
import boto3
import psycopg2

LAG_THRESHOLD_BYTES = int(os.environ.get('LSN_LAG_THRESHOLD_BYTES', 0))
MAX_WAIT_SECONDS = int(os.environ.get('LSN_MAX_WAIT_SECONDS', 300))
POLL_INTERVAL_SECONDS = 10


def _connect(host, port, user, password, dbname):
    return psycopg2.connect(
        host=host, port=port, user=user, password=password,
        dbname=dbname, sslmode='require', connect_timeout=10,
    )


def _scalar(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params or ())
        return cur.fetchone()[0]


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    source_instance_id = event['sourceInstanceId']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')
    dbname = event.get('databaseName', 'appdb')

    rds = boto3.client('rds', region_name=region)
    secrets = boto3.client('secretsmanager', region_name=region)
    creds = json.loads(
        secrets.get_secret_value(SecretId=f'/aurora/{cluster_id}/db-credentials')['SecretString']
    )
    user = creds['username']
    password = creds['password']

    src = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)['DBInstances'][0]['Endpoint']
    cluster = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)['DBClusters'][0]

    source_host, source_port = src['Address'], src['Port']
    replica_host, replica_port = cluster['Endpoint'], cluster['Port']

    deadline = time.time() + MAX_WAIT_SECONDS
    polls = 0
    while True:
        polls += 1
        src_conn = _connect(source_host, source_port, user, password, dbname)
        try:
            source_lsn = _scalar(src_conn, 'SELECT pg_current_wal_lsn()')
        finally:
            src_conn.close()

        rep_conn = _connect(replica_host, replica_port, user, password, dbname)
        try:
            replica_lsn = _scalar(rep_conn, 'SELECT pg_last_wal_replay_lsn()')
            lag_bytes = int(_scalar(rep_conn, 'SELECT pg_wal_lsn_diff(%s, %s)', (source_lsn, replica_lsn)))
        finally:
            rep_conn.close()

        if lag_bytes <= LAG_THRESHOLD_BYTES:
            return {
                'status': 'synced',
                'sourceLsn': str(source_lsn),
                'replicaLsn': str(replica_lsn),
                'lagBytes': lag_bytes,
                'polls': polls,
                'message': f'Replica caught up (lag {lag_bytes} bytes, threshold {LAG_THRESHOLD_BYTES}). Safe to promote.',
            }

        if time.time() >= deadline:
            raise Exception(
                f'WAL replay gate failed for {aurora_cluster_id}: {lag_bytes} bytes behind source '
                f'after {MAX_WAIT_SECONDS}s ({polls} polls, threshold {LAG_THRESHOLD_BYTES}). '
                f'Do not promote. Check replica health and write volume on the source.'
            )
        time.sleep(POLL_INTERVAL_SECONDS)
