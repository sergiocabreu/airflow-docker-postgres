import logging
import json
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pendulum
import psycopg2
import requests
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from psycopg2.extras import execute_values
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

DB_CONFIG = {
    "host": "laboratorio-postgres",
    "port": 5432,
    "database": "airflow",
    "user": "airflow",
    "password": "1234",
}

API_BASE_URL = (
    "https://api-dados-abertos.cearatransparente.ce.gov.br/transparencia/contratos/convenios"
)

DIAS_RETROATIVOS = 30
CONTAMINACAO = 0.05


def get_db_connection():
    return psycopg2.connect(**DB_CONFIG)


def criar_tabelas_se_nao_existirem():
    ddl_contratos = """
        CREATE TABLE IF NOT EXISTS convenios_sergio (
            id                  BIGSERIAL PRIMARY KEY,
            numero_contrato     TEXT,
            objeto              TEXT,
            fornecedor_nome     TEXT,
            fornecedor_cnpj     TEXT,
            orgao_nome          TEXT,
            modalidade          TEXT,
            valor_inicial       NUMERIC(18, 2),
            valor_global        NUMERIC(18, 2),
            data_assinatura     DATE,
            data_inicio_vigencia DATE,
            data_fim_vigencia    DATE,
            prazo_vigencia_dias  INTEGER,
            json_original        JSONB,
            inserido_em          TIMESTAMP DEFAULT NOW(),
            UNIQUE(numero_contrato, data_assinatura)
        );
    """
    ddl_anomalias = """
        CREATE TABLE IF NOT EXISTS anomalias_convenios_sergio (
            id                  BIGSERIAL PRIMARY KEY,
            numero_contrato     TEXT,
            objeto              TEXT,
            fornecedor_nome     TEXT,
            orgao_nome          TEXT,
            valor_global        NUMERIC(18, 2),
            prazo_vigencia_dias INTEGER,
            score_anomalia      NUMERIC(10, 6),
            percentil_risco     INTEGER,
            nivel_risco         TEXT,
            data_assinatura     DATE,
            detectado_em        TIMESTAMP DEFAULT NOW()
        );
    """
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(ddl_contratos)
            cur.execute(ddl_anomalias)
        conn.commit()
    logger.info("Tabelas verificadas/criadas com sucesso.")


def extrair_contratos():
    hoje = datetime.now()
    data_fim = hoje.strftime("%d/%m/%Y")
    data_inicio = (hoje - timedelta(days=DIAS_RETROATIVOS)).strftime("%d/%m/%Y")

    logger.info(f"Buscando convenios de {data_inicio} até {data_fim}")

    todos_contratos = []
    pagina_atual = 1
    total_paginas = None

    while True:
        params = {
            "page": pagina_atual,
            "data_assinatura_inicio": data_inicio,
            "data_assinatura_fim": data_fim,
        }
        try:
            response = requests.get(API_BASE_URL, params=params, timeout=30)
            response.raise_for_status()
        except requests.exceptions.Timeout:
            logger.error(f"Timeout na página {pagina_atual}. Encerrando extração.")
            break
        except requests.exceptions.HTTPError as e:
            logger.error(f"Erro HTTP {e.response.status_code} na página {pagina_atual}: {e}")
            break

        dados = response.json()
        registros = dados.get("data", [])
        meta = dados.get("sumary", {})

        if total_paginas is None:
            total_paginas = meta.get("total_pages", 1)
            total_registros = meta.get("total_records", 0)
            logger.info(f"Total de registros: {total_registros} | Total de páginas: {total_paginas}")

        todos_contratos.extend(registros)
        logger.info(f"Página {pagina_atual}/{total_paginas} — {len(registros)} registros coletados")

        if pagina_atual >= total_paginas or not registros:
            break
        pagina_atual += 1

    logger.info(f"Extração concluída: {len(todos_contratos)} convenios no total.")
    return todos_contratos


def preparar_registros(contratos_raw):
    if not contratos_raw:
        logger.warning("Nenhum contrato recebido para preparar.")
        return []

    def parse_data(valor):
        if not valor:
            return None
        s = str(valor)
        if "T" in s:
            s = s.split("T")[0]
        for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
            try:
                d = datetime.strptime(s, fmt).date()
                if d.year < 1900:
                    return None
                return d
            except ValueError:
                continue
        return None

    def parse_valor(v):
        if v is None:
            return None
        try:
            return float(str(v).replace("R$", "").replace(".", "").replace(",", ".").strip())
        except (ValueError, AttributeError):
            return None

    registros = []
    for c in contratos_raw:
        data_assinatura = parse_data(c.get("data_assinatura"))
        data_inicio = parse_data(c.get("data_inicio"))
        data_fim = parse_data(c.get("data_termino"))

        prazo_dias = None
        if data_inicio and data_fim and data_fim > data_inicio:
            prazo_dias = (data_fim - data_inicio).days

        valor_inicial = parse_valor(c.get("valor_contrato"))
        valor_global = parse_valor(c.get("valor_atualizado_concedente") or c.get("valor_contrato"))

        registros.append((
            c.get("num_contrato"),
            c.get("descricao_objeto"),
            c.get("descricao_nome_credor"),
            c.get("plain_cpf_cnpj_financiador") or c.get("cpf_cnpj_financiador"),
            c.get("cod_orgao"),
            c.get("descricao_modalidade"),
            valor_inicial,
            valor_global,
            data_assinatura,
            data_inicio,
            data_fim,
            prazo_dias,
            json.dumps(c, ensure_ascii=False),
        ))

    return registros


def salvar_postgres(registros):
    if not registros:
        logger.warning("Nenhum contrato recebido para salvar.")
        return 0

    criar_tabelas_se_nao_existirem()

    sql = """
        INSERT INTO convenios_sergio (
            numero_contrato, objeto, fornecedor_nome, fornecedor_cnpj,
            orgao_nome, modalidade, valor_inicial, valor_global,
            data_assinatura, data_inicio_vigencia, data_fim_vigencia,
            prazo_vigencia_dias, json_original
        ) VALUES %s
        ON CONFLICT (numero_contrato, data_assinatura) DO NOTHING
    """

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, registros, page_size=500)
            inseridos = cur.rowcount
        conn.commit()

    logger.info(f"{len(registros)} convenios processados | {inseridos} novos inseridos no PostgreSQL.")
    return inseridos


def detectar_anomalias():
    logger.info("Carregando convenios do PostgreSQL para detecção de anomalias...")

    sql_leitura = """
        SELECT
            id, numero_contrato, objeto, fornecedor_nome, orgao_nome,
            valor_global, valor_inicial, prazo_vigencia_dias,
            data_assinatura, modalidade
        FROM convenios_sergio
        WHERE
            data_assinatura >= CURRENT_DATE - INTERVAL '90 days'
            AND valor_global IS NOT NULL
            AND valor_global > 0
        ORDER BY data_assinatura DESC
    """

    with get_db_connection() as conn:
        df = pd.read_sql(sql_leitura, conn)

    logger.info(f"Convenios carregados para análise: {len(df)} registros")

    if len(df) < 10:
        logger.warning("Poucos convenios para treinar o modelo. Abortando detecção.")
        return []

    df["valor_por_dia"] = df.apply(
        lambda row: row["valor_global"] / row["prazo_vigencia_dias"]
        if row["prazo_vigencia_dias"] and row["prazo_vigencia_dias"] > 0
        else row["valor_global"],
        axis=1,
    )
    df["log_valor_global"] = np.log1p(df["valor_global"])
    df["log_valor_por_dia"] = np.log1p(df["valor_por_dia"])

    features_modelo = ["log_valor_global", "log_valor_por_dia", "prazo_vigencia_dias"]

    df_modelo = df[features_modelo + ["id", "numero_contrato"]].dropna()
    X = df_modelo[features_modelo].values

    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    modelo = IsolationForest(
        n_estimators=200,
        contamination=CONTAMINACAO,
        random_state=42,
        n_jobs=-1,
    )
    modelo.fit(X_scaled)

    df_modelo = df_modelo.copy()
    df_modelo["predicao"] = modelo.predict(X_scaled)
    df_modelo["score_anomalia"] = modelo.score_samples(X_scaled)

    df_resultado = df_modelo.merge(
        df[["id", "objeto", "fornecedor_nome", "orgao_nome", "valor_global", "data_assinatura"]],
        on="id",
        how="left",
    )

    df_anomalias = df_resultado[df_resultado["predicao"] == -1].copy()

    scores_invertidos = -df_anomalias["score_anomalia"]
    df_anomalias["percentil_risco"] = (scores_invertidos.rank(pct=True) * 100).astype(int)

    def classificar_risco(percentil):
        if percentil >= 90:
            return "ALTO"
        elif percentil >= 70:
            return "MÉDIO"
        else:
            return "BAIXO"

    df_anomalias["nivel_risco"] = df_anomalias["percentil_risco"].apply(classificar_risco)

    qtd_anomalias = len(df_anomalias)
    logger.info(
        f"Anomalias detectadas: {qtd_anomalias} de {len(df_modelo)} convenios analisados "
        f"({qtd_anomalias/len(df_modelo)*100:.1f}%)"
    )

    return df_anomalias.to_dict(orient="records")


def salvar_anomalias(anomalias):
    if not anomalias:
        logger.info("Nenhuma anomalia para salvar.")
        return 0

    registros = [
        (
            a.get("numero_contrato"),
            a.get("objeto"),
            a.get("fornecedor_nome"),
            a.get("orgao_nome"),
            a.get("valor_global"),
            a.get("prazo_vigencia_dias"),
            float(a.get("score_anomalia", 0)),
            int(a.get("percentil_risco", 0)),
            a.get("nivel_risco"),
            a.get("data_assinatura"),
        )
        for a in anomalias
    ]

    sql_truncate = "TRUNCATE TABLE anomalias_convenios_sergio RESTART IDENTITY;"
    sql_insert = """
        INSERT INTO anomalias_convenios_sergio (
            numero_contrato, objeto, fornecedor_nome, orgao_nome,
            valor_global, prazo_vigencia_dias, score_anomalia,
            percentil_risco, nivel_risco, data_assinatura
        ) VALUES %s
    """

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql_truncate)
            execute_values(cur, sql_insert, registros)
        conn.commit()

    df = pd.DataFrame(anomalias)
    resumo = df["nivel_risco"].value_counts().to_dict() if "nivel_risco" in df else {}
    logger.info(
        f"{len(registros)} anomalias salvas. "
        f"Resumo por risco: ALTO={resumo.get('ALTO', 0)}, "
        f"MÉDIO={resumo.get('MÉDIO', 0)}, "
        f"BAIXO={resumo.get('BAIXO', 0)}"
    )

    return len(registros)

# ---------------------------------------------------------------------------
# Tasks da DAG (os dados passam de uma task para a outra via XCom)
# ---------------------------------------------------------------------------
def coletar():
    return extrair_contratos()


def preparar(ti):
    contratos = ti.xcom_pull(task_ids="coletar")
    return preparar_registros(contratos)


def salvar(ti):
    registros = ti.xcom_pull(task_ids="preparar")
    salvar_postgres(registros)
    anomalias = detectar_anomalias()
    salvar_anomalias(anomalias)


# ---------------------------------------------------------------------------
# Definicao da DAG
# ---------------------------------------------------------------------------
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="anomalia_convenios_sergio",
    schedule="0 20 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="America/Fortaleza"),
    catchup=False,
    default_args=default_args,
    tags=["anomalia", "convenios", "sergio", "postgresql"],
) as dag:

    t1 = PythonOperator(task_id="coletar", python_callable=coletar)
    t2 = PythonOperator(task_id="preparar", python_callable=preparar)
    t3 = PythonOperator(task_id="salvar", python_callable=salvar)

    t1 >> t2 >> t3  # pipeline sequencial: coletar -> preparar -> salvar

# ---------------------------------------------------------------------------
# Execução direta
# ---------------------------------------------------------------------------

def main():
    contratos = extrair_contratos()
    registros = preparar_registros(contratos)
    salvar_postgres(registros)
    anomalias = detectar_anomalias()
    salvar_anomalias(anomalias)

if __name__ == "__main__":
    main()
