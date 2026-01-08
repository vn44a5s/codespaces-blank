-- Example: insert a file-based source
INSERT INTO your_catalog.your_schema.metadata_sources
VALUES (
  'my_csv_orders',
  'file',
  '{"path":"/mnt/data/orders/","format":"csv","read_options":{"header":"true","inferSchema":"true"}}',
  'your_catalog.bronze.orders',
  'order_ts',
  NULL,
  'Orders CSV files from landing zone',
  current_timestamp(),
  NULL
);

-- Example: insert a JDBC source
INSERT INTO your_catalog.your_schema.metadata_sources
VALUES (
  'postgres_customers',
  'jdbc',
  '{"url":"jdbc:postgresql://db-host:5432/dbname","table":"public.customers","properties":{"user":"myuser","password":"mypassword"}}',
  'your_catalog.bronze.customers',
  'updated_at',
  NULL,
  'Customers from Postgres',
  current_timestamp(),
  NULL
);
