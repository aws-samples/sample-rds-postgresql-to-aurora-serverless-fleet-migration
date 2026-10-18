"""
Reset sequences after promotion to prevent duplicate key errors.
Aurora sequences may be behind if RDS advanced them after the last WAL ship.
"""
import boto3
import json
import time
import psycopg2


def lambda_handler(event, context):
    aurora_endpoint = event.get('promoteResult', {}).get('auroraEndpoint', '')
    cluster_id = event['clusterId']
    region = event['region']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')

    if not aurora_endpoint:
        rds = boto3.client('rds', region_name=region)
        resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
        aurora_endpoint = resp['DBClusters'][0]['Endpoint']

    secrets = boto3.client('secretsmanager', region_name=region)
    creds = json.loads(
        secrets.get_secret_value(SecretId=f'/aurora/{cluster_id}/db-credentials')['SecretString']
    )

    # Retry connection - Aurora may still be restarting after promotion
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

    with conn.cursor() as cur:
        cur.execute("""
            SELECT s.relname AS seq_name,
                   t.relname AS table_name,
                   a.attname AS column_name
            FROM pg_class s
            JOIN pg_depend d ON d.objid = s.oid
            JOIN pg_class t ON d.refobjid = t.oid
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
            WHERE s.relkind = 'S'
        """)

        sequences_reset = []
        for seq_name, table_name, column_name in cur.fetchall():
            from psycopg2 import sql
            query = sql.SQL("SELECT setval({seq}, COALESCE((SELECT MAX({col}) FROM {tbl}), 1))").format(
                seq=sql.Literal(seq_name),
                col=sql.Identifier(column_name),
                tbl=sql.Identifier(table_name),
            )
            cur.execute(query)
            new_val = cur.fetchone()[0]
            sequences_reset.append({'sequence': seq_name, 'table': table_name, 'newValue': new_val})

    conn.close()

    return {
        'status': 'completed',
        'clusterId': cluster_id,
        'auroraClusterId': aurora_cluster_id,
        'sequencesReset': len(sequences_reset),
        'details': sequences_reset[:20],
    }
