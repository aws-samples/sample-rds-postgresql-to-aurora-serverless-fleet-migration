# psycopg2 Lambda layer

The Lambda handlers in this project connect to PostgreSQL using `psycopg2`, which
is a platform-specific binary. It is intentionally NOT committed to this
repository (see `.gitignore`, which excludes `layers/psycopg2/python/`), so you
must build it once before deploying. The CDK stack expects the layer asset at
this path: `lambda.Code.fromAsset('layers/psycopg2')` in
`lib/migration-pipeline-stack.ts`.

## Build the layer

Build on an Amazon Linux x86_64 host (or an equivalent container) so the compiled
binary matches the Lambda Python 3.12 runtime:

```bash
pip install psycopg2-binary -t layers/psycopg2/python/
```

This produces `layers/psycopg2/python/psycopg2/...`, which CDK then packages as a
Lambda layer. Rebuild if you change the Python runtime version.

## Alternative

Instead of building the layer, reference a public psycopg2 Lambda layer ARN for
your Region and wire it into the stack in place of the `fromAsset` layer. This
avoids committing or building a binary at the cost of depending on an external
layer.
