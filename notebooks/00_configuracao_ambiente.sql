-- Databricks notebook source
SELECT
    current_catalog() AS catalogo_atual,
    current_schema() AS esquema_atual;

-- COMMAND ----------

SHOW CATALOGS;

-- COMMAND ----------

USE CATALOG workspace;

-- COMMAND ----------

SELECT current_catalog() AS catalogo_confirmado;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS pagamentos_bronze;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS pagamentos_silver;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS pagamentos_gold;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS pagamentos_controle;

-- COMMAND ----------

SHOW SCHEMAS LIKE 'pagamentos_*';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS
    pagamentos_controle.teste_ambiente_v1
USING DELTA
AS
SELECT *
FROM VALUES
    (1, 'APROVADA'),
    (2, 'RECUSADA'),
    (3, 'INDETERMINADA')
AS t(id_teste, status_teste);

-- COMMAND ----------

SELECT
    COUNT(*) AS total_registros,
    COUNT(DISTINCT id_teste) AS ids_distintos,
    COUNT(DISTINCT status_teste) AS status_distintos,

    CASE
        WHEN COUNT(*) = 3
         AND COUNT(DISTINCT id_teste) = 3
         AND SUM(
             CASE WHEN id_teste = 1
               AND status_teste = 'APROVADA'
             THEN 1 ELSE 0 END
         ) = 1
         AND SUM(
             CASE WHEN id_teste = 2
               AND status_teste = 'RECUSADA'
             THEN 1 ELSE 0 END
         ) = 1
         AND SUM(
             CASE WHEN id_teste = 3
               AND status_teste = 'INDETERMINADA'
             THEN 1 ELSE 0 END
         ) = 1
        THEN 'APROVADO'
        ELSE 'REPROVADO'
    END AS resultado

FROM pagamentos_controle.teste_ambiente_v1;

-- COMMAND ----------

DESCRIBE DETAIL
    pagamentos_controle.teste_ambiente_v1;