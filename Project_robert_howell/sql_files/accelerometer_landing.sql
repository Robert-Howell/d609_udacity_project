CREATE EXTERNAL TABLE IF NOT EXISTS stedi.accelerometer_landing (
  user string,
  timestamp bigint,
  x double,
  y double,
  z double
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://rhproject/accelerometer/landing/';