-- The kit's Polaris as the catalog `lake`. @CREDENTIAL@ is filled in from the environment when
-- the SQL client starts (README, module 4), so the credential is never written here.
CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://polaris:8181/api/catalog',
  'warehouse' = 'lake',
  'scope' = 'PRINCIPAL_ROLE:ALL',
  'credential' = '@CREDENTIAL@'
);
