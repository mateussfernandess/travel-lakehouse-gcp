-- EXEMPLO de DDL para a camada RAW no BigQuery (NAO e executado por este repositorio).
-- Substitua os placeholders `your-gcp-project` e `your-landing-bucket` pelos seus valores.
-- Cada tabela externa le os CSVs entregues na landing zone do GCS: landing/<entidade>/batch=NNNN/*.csv

CREATE SCHEMA IF NOT EXISTS `your-gcp-project.travel_raw` OPTIONS (location = 'US');

CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project.travel_raw.raw_cost_centers` (
  cost_center_id STRING,
  cost_center_name STRING,
  department STRING,
  region STRING,
  monthly_budget_brl STRING,
  extracted_at STRING
)
WITH PARTITION COLUMNS (batch STRING)
OPTIONS (
  format = 'CSV',
  uris = ['gs://your-landing-bucket/landing/cost_centers/*'],
  hive_partition_uri_prefix = 'gs://your-landing-bucket/landing/cost_centers',
  skip_leading_rows = 1
);

CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project.travel_raw.raw_employees` (
  employee_id STRING,
  full_name STRING,
  cost_center_id STRING,
  job_level STRING,
  home_city STRING,
  extracted_at STRING
)
WITH PARTITION COLUMNS (batch STRING)
OPTIONS (
  format = 'CSV',
  uris = ['gs://your-landing-bucket/landing/employees/*'],
  hive_partition_uri_prefix = 'gs://your-landing-bucket/landing/employees',
  skip_leading_rows = 1
);

CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project.travel_raw.raw_travel_policies` (
  job_level STRING,
  max_flight_fare_brl STRING,
  max_hotel_nightly_brl STRING,
  business_class_allowed STRING,
  min_advance_days STRING,
  extracted_at STRING
)
WITH PARTITION COLUMNS (batch STRING)
OPTIONS (
  format = 'CSV',
  uris = ['gs://your-landing-bucket/landing/travel_policies/*'],
  hive_partition_uri_prefix = 'gs://your-landing-bucket/landing/travel_policies',
  skip_leading_rows = 1
);

CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project.travel_raw.raw_trips` (
  trip_id STRING,
  employee_id STRING,
  origin_city STRING,
  destination_city STRING,
  start_date STRING,
  end_date STRING,
  purpose STRING,
  status STRING,
  requested_at STRING,
  extracted_at STRING
)
WITH PARTITION COLUMNS (batch STRING)
OPTIONS (
  format = 'CSV',
  uris = ['gs://your-landing-bucket/landing/trips/*'],
  hive_partition_uri_prefix = 'gs://your-landing-bucket/landing/trips',
  skip_leading_rows = 1
);

CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project.travel_raw.raw_flight_bookings` (
  flight_booking_id STRING,
  trip_id STRING,
  airline STRING,
  cabin_class STRING,
  fare_brl STRING,
  booked_at STRING,
  extracted_at STRING
)
WITH PARTITION COLUMNS (batch STRING)
OPTIONS (
  format = 'CSV',
  uris = ['gs://your-landing-bucket/landing/flight_bookings/*'],
  hive_partition_uri_prefix = 'gs://your-landing-bucket/landing/flight_bookings',
  skip_leading_rows = 1
);

CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project.travel_raw.raw_hotel_bookings` (
  hotel_booking_id STRING,
  trip_id STRING,
  hotel_name STRING,
  city STRING,
  check_in STRING,
  check_out STRING,
  nightly_rate_brl STRING,
  booked_at STRING,
  extracted_at STRING
)
WITH PARTITION COLUMNS (batch STRING)
OPTIONS (
  format = 'CSV',
  uris = ['gs://your-landing-bucket/landing/hotel_bookings/*'],
  hive_partition_uri_prefix = 'gs://your-landing-bucket/landing/hotel_bookings',
  skip_leading_rows = 1
);

CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project.travel_raw.raw_expenses` (
  expense_id STRING,
  trip_id STRING,
  category STRING,
  amount STRING,
  currency STRING,
  expense_date STRING,
  extracted_at STRING
)
WITH PARTITION COLUMNS (batch STRING)
OPTIONS (
  format = 'CSV',
  uris = ['gs://your-landing-bucket/landing/expenses/*'],
  hive_partition_uri_prefix = 'gs://your-landing-bucket/landing/expenses',
  skip_leading_rows = 1
);
