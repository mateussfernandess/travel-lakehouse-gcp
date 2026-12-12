// Helpers SQL usados nos SQLX. Isolam diferencas de dialeto:
// o runner local (src/travel_lakehouse/dataform_local.py) tem equivalentes DuckDB.

/** Numero de dias entre duas datas (end - start). */
function daysBetween(startCol, endCol) {
  return `DATE_DIFF(${endCol}, ${startCol}, DAY)`;
}

/** Primeiro dia do mes de uma data. */
function monthStart(col) {
  return `DATE_TRUNC(${col}, MONTH)`;
}

module.exports = { daysBetween, monthStart };
