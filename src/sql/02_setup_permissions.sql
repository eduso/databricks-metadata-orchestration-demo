-- Optional — grant demo read access across the catalog.
-- Customize to your groups. Skip if single-user demo.

GRANT USE CATALOG ON CATALOG ${catalog} TO `account users`;

GRANT USE SCHEMA ON SCHEMA ${catalog}.control TO `account users`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.bronze  TO `account users`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.silver  TO `account users`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.gold    TO `account users`;

GRANT SELECT ON SCHEMA ${catalog}.control TO `account users`;
GRANT SELECT ON SCHEMA ${catalog}.bronze  TO `account users`;
GRANT SELECT ON SCHEMA ${catalog}.silver  TO `account users`;
GRANT SELECT ON SCHEMA ${catalog}.gold    TO `account users`;
