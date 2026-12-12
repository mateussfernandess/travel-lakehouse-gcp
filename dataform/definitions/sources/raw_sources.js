// Camada RAW: tabelas externas do BigQuery apontando para a landing zone no GCS
// (ver infra/bigquery/external_tables.sql). Todas as colunas chegam como STRING.
const entities = [
  "cost_centers",
  "employees",
  "travel_policies",
  "trips",
  "flight_bookings",
  "hotel_bookings",
  "expenses",
];

entities.forEach((entity) =>
  declare({
    schema: dataform.projectConfig.vars.raw_dataset,
    name: `raw_${entity}`,
    description: `Tabela externa sobre gs://<bucket>/landing/${entity}/`,
  })
);
