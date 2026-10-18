"""
Drain active connections on the RDS source before promotion.
Terminates idle-in-transaction sessions and waits for active queries to complete.
Note: ALTER SYSTEM is not available on RDS - use pg_terminate_backend instead.
"""
import boto3
import json
import psycopg2
import time

DRAIN_WAIT_SECONDS = 30


def lambda_handler(event, context):
    region = event['region']
    source_instance_id = event['sourceInstanceId']
    cluster_id = event['clusterId']

    rds = boto3.client('rds', region_name=region)

    # Get source endpoint
    resp = rds.describe_db_instances(DBInstanceIdentifier=source_instance_id)
    source_endpoint = resp['DBInstances'][0]['Endpoint']['Address']

    # Get credentials
    secrets = boto3.client('secretsmanager', region_name=region)
    creds = json.loads(
        secrets.get_secret_value(SecretId=f'/aurora/{cluster_id}/db-credentials')['SecretString']
    )

    conn = psycopg2.connect(
        host=source_endpoint,
        dbname='appdb',
        user=creds['username'],
        password=creds['password'],
        sslmode='require'
    )
    conn.autocommit = True

    with conn.cursor() as cur:
        # Count active connections before drain
        cur.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE state != 'idle' AND pid != pg_backend_pid()"
        )
        active_before = cur.fetchone()[0]

        # Terminate idle-in-transaction sessions (stuck transactions)
        cur.execute("""
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE state = 'idle in transaction'
              AND pid != pg_backend_pid()
              AND state_change < NOW() - INTERVAL '10 seconds'
        """)
        terminated = cur.rowcount

    conn.close()

    # Wait for active queries to complete naturally
    time.sleep(DRAIN_WAIT_SECONDS)

    # Check remaining connections
    conn = psycopg2.connect(
        host=source_endpoint,
        dbname='appdb',
        user=creds['username'],
        password=creds['password'],
        sslmode='require'
    )
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE state != 'idle' AND pid != pg_backend_pid()"
        )
        active_after = cur.fetchone()[0]
    conn.close()

    return {
        'status': 'drained',
        'clusterId': cluster_id,
        'activeConnectionsBefore': active_before,
        'activeConnectionsAfter': active_after,
        'terminatedIdleTx': terminated,
        'drainWaitSeconds': DRAIN_WAIT_SECONDS,
        'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
    }
