"""
================================================================================
PROYECTO: COMMUNITY 360 - FASE 2
SCRIPT: etl.py
DESCRIPCIÓN:
    Pipeline ETL reproducible para procesar los datos de la comunidad virtual:
    - Usuarios (comunidad_virtual_usuarios.csv)
    - Interacciones (comunidad_virtual_1000_interacciones.csv)
    Ejecuta 8 etapas secuenciales de limpieza, estandarización, validación,
    privacidad, generación de archivos depurados y carga al esquema normalizado
    en PostgreSQL (Render) con tablas: ubicaciones, usuarios e interacciones (JSONB).
================================================================================
"""

import os
import sys
import json
from datetime import datetime
from typing import List, Tuple, Dict, Any, Optional
import numpy as np
import pandas as pd
import psycopg2
from psycopg2 import extras
from dotenv import load_dotenv


# ==============================================================================
# CLASE DE BITÁCORA Y REGISTRO (LOGGER)
# ==============================================================================
class ETLLogger:
    """Maneja el registro ordenado en consola y en el archivo de bitácora."""

    def __init__(self):
        self.logs: List[str] = []

    def log(self, message: str = ""):
        """Imprime en consola y almacena en memoria."""
        print(message)
        self.logs.append(message)

    def header(self, stage_number: int, stage_title: str):
        """Imprime un encabezado formateado para cada etapa."""
        banner = "=" * 80
        msg = f"\n{banner}\nETAPA {stage_number}: {stage_title.upper()}\n{banner}"
        self.log(msg)

    def subheader(self, text: str):
        """Imprime un subtítulo descriptivo."""
        self.log(f"\n--- {text} ---")

    def save_to_file(self, filepath: str):
        """Guarda la bitácora acumulada en un archivo de texto."""
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        with open(filepath, "w", encoding="utf-8") as f:
            f.write("\n".join(self.logs) + "\n")


# ==============================================================================
# VALORES NULOS EQUIVALENTES
# ==============================================================================
NULL_EQUIVALENTS = {
    "", "null", "NULL", "Null", "N/A", "n/a", "NA", "na", "None", "none", "nan", "NAN", "NaN"
}


# ==============================================================================
# FUNCIONES AUXILIARES
# ==============================================================================
def parse_etiquetas(val: Any) -> Optional[List[str]]:
    """
    Convierte una cadena multivaluada delimitada por '|' en una lista de strings,
    o None si está vacía.
    """
    if val is None or pd.isna(val):
        return None
    val_str = str(val).strip()
    if not val_str or val_str in NULL_EQUIVALENTS:
        return None
    tags = [tag.strip() for tag in val_str.split("|") if tag.strip()]
    return tags if len(tags) > 0 else None


def clean_null_value(val: Any) -> Any:
    """Normaliza un valor individual convirtiendo vacíos y marcadores a None."""
    if val is None or pd.isna(val):
        return None
    val_str = str(val).strip()
    if val_str in NULL_EQUIVALENTS:
        return None
    return val_str


def to_db_value(val: Any) -> Any:
    """Prepara un valor para ser enviado a PostgreSQL a través de psycopg2."""
    if val is None:
        return None
    if isinstance(val, (list, tuple)):
        return list(val)
    if isinstance(val, (bool, int, float, str)):
        if isinstance(val, float) and (np.isnan(val) or np.isinf(val)):
            return None
        return val
    if pd.isna(val):
        return None
    return val


def normalizar_clave_ubicacion(pais: Any, estado: Any, ciudad: Any) -> Optional[Tuple[str, str, str]]:
    """
    Construye la clave normalizada (pais, estado, ciudad) para la tabla ubicaciones.
    Retorna None si 'pais' es nulo/vacío. Reemplaza 'estado' o 'ciudad' vacíos
    por 'No especificado'.
    """
    pais_limpio = clean_null_value(pais)
    if not pais_limpio:
        return None
    estado_limpio = clean_null_value(estado) or "No especificado"
    ciudad_limpia = clean_null_value(ciudad) or "No especificado"
    return (pais_limpio, estado_limpio, ciudad_limpia)


# ==============================================================================
# ETAPA 1 - ELIMINACIÓN DE DUPLICADOS
# ==============================================================================
def etapa1_eliminacion_duplicados(
    df_u: pd.DataFrame, df_i: pd.DataFrame, logger: ETLLogger
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """
    Elimina duplicados en:
    - usuarios: por id_usuario y por alias (normalizado a minúsculas sin espacios).
    - interacciones: por id_interaccion.
    """
    logger.header(1, "Eliminación de duplicados")

    cant_u_inicial = len(df_u)
    cant_i_inicial = len(df_i)

    # 1. Duplicados en usuarios por id_usuario o alias normalizado
    dup_u_id = df_u.duplicated(subset=["id_usuario"], keep="first")
    alias_norm = df_u["alias"].astype(str).str.strip().str.lower()
    dup_u_alias = alias_norm.duplicated(keep="first")

    dup_u_mask = dup_u_id | dup_u_alias
    cant_u_dup = int(dup_u_mask.sum())
    df_u_clean = df_u[~dup_u_mask].copy()

    # 2. Duplicados en interacciones por id_interaccion
    dup_i_mask = df_i.duplicated(subset=["id_interaccion"], keep="first")
    cant_i_dup = int(dup_i_mask.sum())
    df_i_clean = df_i[~dup_i_mask].copy()

    logger.log(f"• Usuarios iniciales:                {cant_u_inicial}")
    logger.log(f"  - Duplicados detectados y eliminados: {cant_u_dup} (por id_usuario o alias)")
    logger.log(f"  - Usuarios restantes:                {len(df_u_clean)}")

    logger.log(f"• Interacciones iniciales:           {cant_i_inicial}")
    logger.log(f"  - Duplicados detectados y eliminados: {cant_i_dup} (por id_interaccion)")
    logger.log(f"  - Interacciones restantes:           {len(df_i_clean)}")

    stats = {
        "usuarios_iniciales": cant_u_inicial,
        "usuarios_duplicados": cant_u_dup,
        "interacciones_iniciales": cant_i_inicial,
        "interacciones_duplicadas": cant_i_dup,
    }
    return df_u_clean, df_i_clean, stats


# ==============================================================================
# ETAPA 2 - NORMALIZACIÓN DE VALORES VACÍOS Y NULOS
# ==============================================================================
def etapa2_normalizacion_nulos(
    df_u: pd.DataFrame, df_i: pd.DataFrame, logger: ETLLogger
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """
    - Limpia espacios en blanco al inicio/final en columnas de texto y convierte
      cadenas vacías y marcadores ("null", "N/A", etc.) a None/NaN.
    - Cuando tipo == 'reaccion' y texto sea nulo, asegura texto = None y longitud_texto = 0.
    - Reporta el conteo de valores nulos normalizados por columna.
    """
    logger.header(2, "Normalización de valores vacíos y nulos")

    text_cols_u = df_u.select_dtypes(include=["object", "string"]).columns
    for col in text_cols_u:
        df_u[col] = df_u[col].apply(clean_null_value)

    text_cols_i = df_i.select_dtypes(include=["object", "string"]).columns
    for col in text_cols_i:
        df_i[col] = df_i[col].apply(clean_null_value)

    # Regla específica: tipo == 'reaccion' y texto nulo
    mask_reaccion = (df_i["tipo"] == "reaccion") & (df_i["texto"].isna() | (df_i["texto"] == ""))
    cant_reacciones_ajustadas = int(mask_reaccion.sum())
    df_i.loc[mask_reaccion, "texto"] = None
    df_i.loc[mask_reaccion, "longitud_texto"] = 0

    logger.log(f"• Interacciones de tipo 'reaccion' con texto nulo normalizadas: {cant_reacciones_ajustadas}")
    logger.log("  (Se aseguró consistencia: texto = None, longitud_texto = 0)")

    logger.subheader("Conteo de valores nulos por columna en 'usuarios'")
    nulls_u = df_u.isna().sum()
    nulls_u_nonzero = nulls_u[nulls_u > 0]
    if len(nulls_u_nonzero) == 0:
        logger.log("  Ninguna columna contiene valores nulos.")
    else:
        for col, cnt in nulls_u_nonzero.items():
            logger.log(f"  - {col:<25}: {cnt:>5} nulos ({cnt / len(df_u):.1%})")

    logger.subheader("Conteo de valores nulos por columna en 'interacciones'")
    nulls_i = df_i.isna().sum()
    nulls_i_nonzero = nulls_i[nulls_i > 0]
    if len(nulls_i_nonzero) == 0:
        logger.log("  Ninguna columna contiene valores nulos.")
    else:
        for col, cnt in nulls_i_nonzero.items():
            logger.log(f"  - {col:<25}: {cnt:>5} nulos ({cnt / len(df_i):.1%})")

    stats = {
        "reacciones_ajustadas": cant_reacciones_ajustadas,
        "nulos_usuarios": nulls_u.to_dict(),
        "nulos_interacciones": nulls_i.to_dict(),
    }
    return df_u, df_i, stats


# ==============================================================================
# ETAPA 3 - ESTANDARIZACIÓN DE FECHAS, CATEGORÍAS Y FORMATOS
# ==============================================================================
def etapa3_estandarizacion_formatos(
    df_u: pd.DataFrame, df_i: pd.DataFrame, logger: ETLLogger
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """
    - usuarios: fecha_ingreso y ultima_actividad (DD/MM/YYYY) a ISO YYYY-MM-DD.
      estatus y consentimiento_datos a minúsculas sin espacios.
    - interacciones: timestamp a ISO-8601 UTC (TIMESTAMPTZ).
      tipo, tema e idioma a minúsculas sin espacios.
    - etiquetas: separa campo delimitado por '|' en lista de strings.
    """
    logger.header(3, "Estandarización de fechas, categorías y formatos")

    df_u["fecha_ingreso"] = pd.to_datetime(
        df_u["fecha_ingreso"], format="%d/%m/%Y", errors="coerce"
    ).dt.strftime("%Y-%m-%d")

    df_u["ultima_actividad"] = pd.to_datetime(
        df_u["ultima_actividad"], format="%d/%m/%Y", errors="coerce"
    ).dt.strftime("%Y-%m-%d")

    df_u["estatus"] = df_u["estatus"].astype(str).str.strip().str.lower()
    df_u["consentimiento_datos"] = df_u["consentimiento_datos"].astype(str).str.strip().str.lower()

    df_i["timestamp"] = pd.to_datetime(
        df_i["timestamp"], utc=True, errors="coerce"
    ).dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    df_i["tipo"] = df_i["tipo"].astype(str).str.strip().str.lower()
    df_i["tema"] = df_i["tema"].astype(str).str.strip().str.lower()
    df_i["idioma"] = df_i["idioma"].astype(str).str.strip().str.lower()

    df_i["etiquetas"] = df_i["etiquetas"].apply(parse_etiquetas)
    cant_con_etiquetas = int(df_i["etiquetas"].notna().sum())

    logger.log("• Fechas de usuarios convertidas exitosamente a formato ISO (YYYY-MM-DD).")
    logger.log("• Categorías 'estatus' y 'consentimiento_datos' normalizadas a minúsculas.")
    logger.log("• Timestamps de interacciones homologados a formato ISO-8601 UTC.")
    logger.log("• Categorías 'tipo', 'tema' e 'idioma' normalizadas a minúsculas.")
    logger.log(f"• Campo 'etiquetas' convertido a listas nativas: {cant_con_etiquetas} registros con etiquetas.")

    muestra_tag = df_i[df_i["etiquetas"].notna()][["id_interaccion", "etiquetas"]].head(2)
    logger.log("  Ejemplo de etiquetas parseadas:")
    for _, row in muestra_tag.iterrows():
        logger.log(f"    - {row['id_interaccion']}: {row['etiquetas']}")

    stats = {
        "registros_con_etiquetas": cant_con_etiquetas,
    }
    return df_u, df_i, stats


# ==============================================================================
# ETAPA 4 - VALIDACIÓN ESTRICTA DE TIPOS DE DATOS
# ==============================================================================
def etapa4_validacion_tipos(
    df_u: pd.DataFrame, df_i: pd.DataFrame, logger: ETLLogger
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """
    Verifica tipos antes de cargar:
    - Enteros: mensajes_30d, reacciones_30d, eventos_asistidos, comisiones_compradas,
               longitud_texto, reacciones_recibidas.
    - Flotantes: latitud, longitud, sentimiento_promedio, sentimiento en [-1, 1].
    - Booleano: es_artista (1/0 -> True/False).
    - Fechas válidas.
    """
    logger.header(4, "Validación estricta de tipos de datos")

    filas_u_inicial = len(df_u)
    filas_i_inicial = len(df_i)

    # 1. Booleano: es_artista
    df_u["es_artista"] = df_u["es_artista"].apply(
        lambda x: True if str(x).strip() in ("1", "true", "True")
        else False if str(x).strip() in ("0", "false", "False")
        else None
    )
    mask_es_artista_valido = df_u["es_artista"].notna()

    # 2. Enteros en usuarios
    int_cols_u = ["mensajes_30d", "reacciones_30d", "eventos_asistidos", "comisiones_compradas"]
    mask_int_u = pd.Series(True, index=df_u.index)
    for c in int_cols_u:
        numeric_series = pd.to_numeric(df_u[c], errors="coerce")
        mask_int_u &= numeric_series.notna() & (numeric_series % 1 == 0)
        df_u[c] = numeric_series.fillna(0).astype(int)

    # 3. Flotantes en usuarios
    sent_u = pd.to_numeric(df_u["sentimiento_promedio"], errors="coerce")
    mask_sent_u = sent_u.notna() & (sent_u >= -1.0) & (sent_u <= 1.0)
    df_u["sentimiento_promedio"] = sent_u

    df_u["latitud"] = pd.to_numeric(df_u["latitud"], errors="coerce")
    df_u["longitud"] = pd.to_numeric(df_u["longitud"], errors="coerce")

    # 4. Fechas válidas en usuarios
    mask_fechas_u = df_u["fecha_ingreso"].notna() & df_u["ultima_actividad"].notna()

    mask_u_valida = mask_es_artista_valido & mask_int_u & mask_sent_u & mask_fechas_u
    cant_u_descartadas = int((~mask_u_valida).sum())
    df_u_valido = df_u[mask_u_valida].copy()

    # 5. Enteros en interacciones
    int_cols_i = ["longitud_texto", "reacciones_recibidas"]
    mask_int_i = pd.Series(True, index=df_i.index)
    for c in int_cols_i:
        numeric_series = pd.to_numeric(df_i[c], errors="coerce")
        mask_int_i &= numeric_series.notna() & (numeric_series % 1 == 0)
        df_i[c] = numeric_series.fillna(0).astype(int)

    # 6. Flotante sentimiento en interacciones en [-1, 1]
    sent_i = pd.to_numeric(df_i["sentimiento"], errors="coerce")
    mask_sent_i = sent_i.notna() & (sent_i >= -1.0) & (sent_i <= 1.0)
    df_i["sentimiento"] = sent_i

    # 7. Timestamps válidos
    mask_ts_i = df_i["timestamp"].notna()

    mask_i_valida = mask_int_i & mask_sent_i & mask_ts_i
    cant_i_descartadas = int((~mask_i_valida).sum())
    df_i_valido = df_i[mask_i_valida].copy()

    logger.log(f"• Usuarios validados: {len(df_u_valido)} de {filas_u_inicial} (descartados por tipo: {cant_u_descartadas})")
    logger.log(f"• Interacciones validadas: {len(df_i_valido)} de {filas_i_inicial} (descartadas por tipo: {cant_i_descartadas})")
    logger.log("• Validación de rangos:")
    logger.log(f"  - sentimiento_promedio en usuarios: min={df_u_valido['sentimiento_promedio'].min():.3f}, max={df_u_valido['sentimiento_promedio'].max():.3f} (Rango [-1, 1] OK)")
    logger.log(f"  - sentimiento en interacciones:     min={df_i_valido['sentimiento'].min():.3f}, max={df_i_valido['sentimiento'].max():.3f} (Rango [-1, 1] OK)")
    logger.log(f"  - es_artista booleano: True={int((df_u_valido['es_artista'] == True).sum())}, False={int((df_u_valido['es_artista'] == False).sum())}")

    stats = {
        "usuarios_validados": len(df_u_valido),
        "usuarios_descartados_tipo": cant_u_descartadas,
        "interacciones_validadas": len(df_i_valido),
        "interacciones_descartadas_tipo": cant_i_descartadas,
    }
    return df_u_valido, df_i_valido, stats


# ==============================================================================
# ETAPA 5 - VERIFICACIÓN DE INTEGRIDAD REFERENCIAL (id_usuario)
# ==============================================================================
def etapa5_integridad_referencial(
    df_u: pd.DataFrame, df_i: pd.DataFrame, logger: ETLLogger
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """
    Cruza interacciones.id_usuario contra los id_usuario válidos de usuarios.
    Separa las interacciones válidas de las huérfanas.
    """
    logger.header(5, "Verificación de integridad referencial (id_usuario)")

    usuarios_validos = set(df_u["id_usuario"])
    mask_valida = df_i["id_usuario"].isin(usuarios_validos)

    df_i_validas = df_i[mask_valida].copy()
    df_i_huerfanas = df_i[~mask_valida].copy()

    cant_validas = len(df_i_validas)
    cant_huerfanas = len(df_i_huerfanas)

    logger.log(f"• Total de interacciones analizadas:     {len(df_i)}")
    logger.log(f"• Interacciones VÁLIDAS (clave foránea):  {cant_validas} ({cant_validas / len(df_i):.1%})")
    logger.log(f"• Interacciones HUÉRFANAS (rechazadas):   {cant_huerfanas} ({cant_huerfanas / len(df_i):.1%})")
    logger.log("  => Las interacciones huérfanas serán resguardadas en 'output/cuarentena_interacciones_rechazadas.csv'.")

    muestra_ids_huerfanas = df_i_huerfanas["id_usuario"].head(5).tolist()
    logger.log(f"  Ejemplos de id_usuario inexistentes detectados: {muestra_ids_huerfanas}")

    stats = {
        "interacciones_validas": cant_validas,
        "interacciones_huerfanas": cant_huerfanas,
    }
    return df_i_validas, df_i_huerfanas, stats


# ==============================================================================
# ETAPA 6 - REGLA OBLIGATORIA DE PRIVACIDAD (consentimiento_datos == 'no')
# ==============================================================================
def etapa6_regla_privacidad(
    df_u: pd.DataFrame, df_i_valid: pd.DataFrame, logger: ETLLogger
) -> Tuple[pd.DataFrame, pd.DataFrame, Dict[str, Any]]:
    """
    - Para usuarios con consentimiento_datos == 'no':
      Asigna None (NULL) a: pais, estado, ciudad, latitud, longitud y zona_horaria.
      (Por tanto su id_ubicacion en PostgreSQL también será NULL).
    - Para interacciones válidas de esos mismos usuarios:
      Asigna None (NULL) a: pais, estado y ciudad (y su id_ubicacion será NULL).
    """
    logger.header(6, "Regla obligatoria de privacidad (consentimiento_datos == 'no')")

    mask_no_consent_u = df_u["consentimiento_datos"] == "no"
    cols_geo_u = ["pais", "estado", "ciudad", "latitud", "longitud", "zona_horaria"]
    df_u.loc[mask_no_consent_u, cols_geo_u] = None
    cant_usuarios_anonimizados = int(mask_no_consent_u.sum())

    usuarios_sin_consent = set(df_u[mask_no_consent_u]["id_usuario"])
    mask_no_consent_i = df_i_valid["id_usuario"].isin(usuarios_sin_consent)
    cols_geo_i = ["pais", "estado", "ciudad"]
    df_i_valid.loc[mask_no_consent_i, cols_geo_i] = None
    cant_interacciones_anonimizadas = int(mask_no_consent_i.sum())

    logger.log(f"• Usuarios con consentimiento_datos == 'no': {cant_usuarios_anonimizados}")
    logger.log(f"  - Campos anonimizados (NULL): {', '.join(cols_geo_u)} (id_ubicacion = NULL)")
    logger.log(f"• Interacciones válidas de usuarios sin consentimiento: {cant_interacciones_anonimizadas}")
    logger.log(f"  - Campos anonimizados (NULL): {', '.join(cols_geo_i)} (id_ubicacion = NULL)")

    logger.subheader("Ejemplo de registro de usuario anonimizado en consola")
    ejemplo = df_u[mask_no_consent_u].iloc[0]
    logger.log(f"  ID Usuario:           {ejemplo['id_usuario']}")
    logger.log(f"  Alias:                {ejemplo['alias']}")
    logger.log(f"  Consentimiento datos: {ejemplo['consentimiento_datos']}")
    for col in cols_geo_u:
        val_str = "None (NULL)" if pd.isna(ejemplo[col]) else str(ejemplo[col])
        logger.log(f"  {col.replace('_', ' ').capitalize():<22}: {val_str}")

    stats = {
        "usuarios_anonimizados": cant_usuarios_anonimizados,
        "interacciones_anonimizadas": cant_interacciones_anonimizadas,
    }
    return df_u, df_i_valid, stats


# ==============================================================================
# ETAPA 7 - GENERACIÓN DE ARCHIVOS DEPURADOS LOCALES
# ==============================================================================
def etapa7_generacion_archivos(
    df_u: pd.DataFrame,
    df_i_valid: pd.DataFrame,
    df_i_huerfanas: pd.DataFrame,
    stats_global: Dict[str, Any],
    logger: ETLLogger,
    output_dir: str = "output",
) -> Dict[str, str]:
    """
    Crea la carpeta output/ si no existe y exporta:
    - output/usuarios_depurados.csv
    - output/interacciones_depuradas.csv
    - output/cuarentena_interacciones_rechazadas.csv
    - output/bitacora_etl.txt
    """
    logger.header(7, "Generación de archivos depurados locales")

    os.makedirs(output_dir, exist_ok=True)

    path_u = os.path.join(output_dir, "usuarios_depurados.csv")
    path_i = os.path.join(output_dir, "interacciones_depuradas.csv")
    path_cuarentena = os.path.join(output_dir, "cuarentena_interacciones_rechazadas.csv")
    path_bitacora = os.path.join(output_dir, "bitacora_etl.txt")

    df_u.to_csv(path_u, index=False, encoding="utf-8")
    size_u = os.path.getsize(path_u)

    df_i_valid_csv = df_i_valid.copy()
    df_i_valid_csv["etiquetas"] = df_i_valid_csv["etiquetas"].apply(
        lambda x: "|".join(x) if isinstance(x, list) else ""
    )
    df_i_valid_csv.to_csv(path_i, index=False, encoding="utf-8")
    size_i = os.path.getsize(path_i)

    df_i_huerfanas_csv = df_i_huerfanas.copy()
    df_i_huerfanas_csv["etiquetas"] = df_i_huerfanas_csv["etiquetas"].apply(
        lambda x: "|".join(x) if isinstance(x, list) else ""
    )
    df_i_huerfanas_csv.to_csv(path_cuarentena, index=False, encoding="utf-8")
    size_cuarentena = os.path.getsize(path_cuarentena)

    logger.log(f"• Archivo generado: {path_u} ({len(df_u)} registros, {size_u / 1024:.1f} KB)")
    logger.log(f"• Archivo generado: {path_i} ({len(df_i_valid)} registros, {size_i / 1024:.1f} KB)")
    logger.log(f"• Archivo generado: {path_cuarentena} ({len(df_i_huerfanas)} registros, {size_cuarentena / 1024:.1f} KB)")

    logger.subheader("Resumen consolidado antes y después del procesamiento")
    logger.log(f"  - Usuarios brutos:             {stats_global.get('usuarios_iniciales', len(df_u))}")
    logger.log(f"  - Usuarios duplicados:         {stats_global.get('usuarios_duplicados', 0)}")
    logger.log(f"  - Usuarios anonimizados:       {stats_global.get('usuarios_anonimizados', 0)}")
    logger.log(f"  - Usuarios limpios finales:    {len(df_u)}")
    logger.log(f"  - Interacciones brutas:        {stats_global.get('interacciones_iniciales', len(df_i_valid) + len(df_i_huerfanas))}")
    logger.log(f"  - Interacciones duplicadas:    {stats_global.get('interacciones_duplicadas', 0)}")
    logger.log(f"  - Interacciones huérfanas:     {len(df_i_huerfanas)} (en cuarentena)")
    logger.log(f"  - Interacciones anonimizadas:  {stats_global.get('interacciones_anonimizadas', 0)}")
    logger.log(f"  - Interacciones válidas cargables: {len(df_i_valid)}")

    logger.log(f"• Bitácora registrada en: {path_bitacora}")
    logger.save_to_file(path_bitacora)

    return {
        "usuarios": path_u,
        "interacciones": path_i,
        "cuarentena": path_cuarentena,
        "bitacora": path_bitacora,
    }


# ==============================================================================
# ETAPA 8 - CARGA AL ESQUEMA NORMALIZADO EN POSTGRESQL (RENDER)
# ==============================================================================
DDL_UBICACIONES = """
CREATE TABLE IF NOT EXISTS ubicaciones (
    id_ubicacion SERIAL PRIMARY KEY,
    pais VARCHAR(100) NOT NULL,
    estado VARCHAR(100) NOT NULL DEFAULT 'No especificado',
    ciudad VARCHAR(100) NOT NULL DEFAULT 'No especificado',
    zona_horaria VARCHAR(100),
    latitud NUMERIC,
    longitud NUMERIC,
    UNIQUE (pais, estado, ciudad)
);
"""

DDL_USUARIOS = """
CREATE TABLE IF NOT EXISTS usuarios (
    id_usuario VARCHAR(50) PRIMARY KEY,
    alias VARCHAR(100) NOT NULL,
    fecha_ingreso DATE NOT NULL,
    id_ubicacion INTEGER REFERENCES ubicaciones(id_ubicacion),
    rango_edad VARCHAR(50) NOT NULL,
    especie_fursona VARCHAR(100) NOT NULL,
    interes_principal VARCHAR(100) NOT NULL,
    plataforma_principal VARCHAR(100) NOT NULL,
    es_artista BOOLEAN NOT NULL,
    mensajes_30d INTEGER DEFAULT 0,
    reacciones_30d INTEGER DEFAULT 0,
    eventos_asistidos INTEGER DEFAULT 0,
    comisiones_compradas INTEGER DEFAULT 0,
    sentimiento_promedio NUMERIC,
    ultima_actividad DATE,
    estatus VARCHAR(50),
    consentimiento_datos VARCHAR(10) NOT NULL
);
"""

DDL_INTERACCIONES = """
CREATE TABLE IF NOT EXISTS interacciones (
    id_interaccion VARCHAR(50) PRIMARY KEY,
    id_usuario VARCHAR(50) NOT NULL REFERENCES usuarios(id_usuario),
    id_ubicacion INTEGER REFERENCES ubicaciones(id_ubicacion),
    timestamp TIMESTAMPTZ NOT NULL,
    canal VARCHAR(100) NOT NULL,
    tipo VARCHAR(50) NOT NULL,
    tema VARCHAR(100),
    sentimiento NUMERIC,
    detalles JSONB NOT NULL DEFAULT '{}'::jsonb
);
"""


def extraer_ubicaciones_unicas(
    df_u: pd.DataFrame, df_i_valid: pd.DataFrame
) -> Dict[Tuple[str, str, str], Tuple[Optional[str], Optional[float], Optional[float]]]:
    """
    Paso A (preparación): Extrae las combinaciones únicas de (pais, estado, ciudad)
    tanto de usuarios con consentimiento como de interacciones válidas.
    Reemplaza estado o ciudad vacíos por 'No especificado' y conserva
    zona_horaria, latitud y longitud cuando existan.
    """
    ubicaciones: Dict[Tuple[str, str, str], Tuple[Optional[str], Optional[float], Optional[float]]] = {}

    # 1. Extraer desde usuarios con consentimiento != 'no'
    for row in df_u.to_dict(orient="records"):
        if row.get("consentimiento_datos") == "no":
            continue
        clave = normalizar_clave_ubicacion(row.get("pais"), row.get("estado"), row.get("ciudad"))
        if not clave:
            continue

        zh = clean_null_value(row.get("zona_horaria"))
        lat = to_db_value(row.get("latitud"))
        lon = to_db_value(row.get("longitud"))

        if clave not in ubicaciones:
            ubicaciones[clave] = (zh, lat, lon)
        else:
            prev_zh, prev_lat, prev_lon = ubicaciones[clave]
            ubicaciones[clave] = (
                prev_zh or zh,
                prev_lat if prev_lat is not None else lat,
                prev_lon if prev_lon is not None else lon,
            )

    # 2. Extraer desde interacciones válidas (solo aquellas con datos geográficos no nulos)
    for row in df_i_valid.to_dict(orient="records"):
        clave = normalizar_clave_ubicacion(row.get("pais"), row.get("estado"), row.get("ciudad"))
        if not clave:
            continue
        if clave not in ubicaciones:
            ubicaciones[clave] = (None, None, None)

    return ubicaciones


def construir_detalles_jsonb(row: Dict[str, Any]) -> Dict[str, Any]:
    """
    Empaqueta los atributos detallados de una interacción en un diccionario
    seguro para serializar a JSONB (sin valores NaN de Pandas).
    """
    texto_val = clean_null_value(row.get("texto"))
    idioma_val = clean_null_value(row.get("idioma"))
    dispositivo_val = clean_null_value(row.get("dispositivo"))

    raw_long = row.get("longitud_texto")
    longitud_val = 0 if (raw_long is None or pd.isna(raw_long)) else int(raw_long)

    raw_reacc = row.get("reacciones_recibidas")
    reacciones_val = 0 if (raw_reacc is None or pd.isna(raw_reacc)) else int(raw_reacc)

    raw_tags = row.get("etiquetas")
    if isinstance(raw_tags, list):
        etiquetas_val = [str(t) for t in raw_tags if t is not None and not pd.isna(t)]
    else:
        etiquetas_val = []

    return {
        "texto": texto_val,
        "longitud_texto": longitud_val,
        "reacciones_recibidas": reacciones_val,
        "idioma": idioma_val,
        "dispositivo": dispositivo_val,
        "etiquetas": etiquetas_val,
    }


def etapa8_cargar_postgresql(
    df_u: pd.DataFrame, df_i_valid: pd.DataFrame, logger: ETLLogger
) -> bool:
    """
    Carga el esquema normalizado en PostgreSQL (Render):
    - Paso A: Inserta ubicaciones únicas con ON CONFLICT (pais, estado, ciudad) DO NOTHING
              y construye el diccionario {(pais, estado, ciudad): id_ubicacion}.
    - Paso B: Inserta usuarios referenciando id_ubicacion (NULL si consentimiento_datos == 'no').
    - Paso C: Inserta interacciones con columnas relacionales + columna detalles JSONB.
    """
    logger.header(8, "Carga al esquema normalizado en PostgreSQL (Render)")

    load_dotenv(override=True)
    db_url = os.getenv("DATABASE_URL")

    if not db_url or "usuario:password@host" in db_url:
        logger.log("[AVISO] DATABASE_URL no está configurada o contiene valores de plantilla (.env.example).")
        logger.log("Para completar la carga a PostgreSQL en Render:")
        logger.log("  1. Configura tu archivo .env con DATABASE_URL.")
        logger.log("  2. Ejecuta nuevamente: python etl.py")
        return False

    conn = None
    try:
        logger.log("• Conectando a PostgreSQL en Render con sslmode='require'...")
        if "sslmode=" not in db_url:
            separator = "&" if "?" in db_url else "?"
            db_url = f"{db_url}{separator}sslmode=require"

        conn = psycopg2.connect(db_url, sslmode="require")
        conn.autocommit = False
        cursor = conn.cursor()

        # Asegurar tablas normalizadas si no existieran
        logger.log("• Verificando tablas 'ubicaciones', 'usuarios' e 'interacciones'...")
        cursor.execute(DDL_UBICACIONES)
        cursor.execute(DDL_USUARIOS)
        cursor.execute(DDL_INTERACCIONES)

        # ----------------------------------------------------------------------
        # PASO A - CARGAR UBICACIONES
        # ----------------------------------------------------------------------
        logger.subheader("Paso A: Carga de ubicaciones únicas")
        ubicaciones_dict_raw = extraer_ubicaciones_unicas(df_u, df_i_valid)
        tuplas_ubicaciones = [
            (pais, estado, ciudad, zh, lat, lon)
            for (pais, estado, ciudad), (zh, lat, lon) in ubicaciones_dict_raw.items()
        ]

        sql_insert_ubicaciones = """
            INSERT INTO ubicaciones (pais, estado, ciudad, zona_horaria, latitud, longitud)
            VALUES %s
            ON CONFLICT (pais, estado, ciudad) DO NOTHING;
        """
        if tuplas_ubicaciones:
            extras.execute_values(cursor, sql_insert_ubicaciones, tuplas_ubicaciones, page_size=500)

        # Consultar todas las ubicaciones para construir el mapa {(pais, estado, ciudad): id_ubicacion}
        cursor.execute("SELECT id_ubicacion, pais, estado, ciudad FROM ubicaciones;")
        mapa_ubicaciones: Dict[Tuple[str, str, str], int] = {
            (row[1], row[2], row[3]): row[0] for row in cursor.fetchall()
        }
        logger.log(f"• Combinaciones únicas extraídas del ETL: {len(tuplas_ubicaciones)}")
        logger.log(f"• Mapa de ubicaciones cargado en memoria: {len(mapa_ubicaciones)} registros")

        # ----------------------------------------------------------------------
        # PASO B - CARGAR USUARIOS CON id_ubicacion
        # ----------------------------------------------------------------------
        logger.subheader("Paso B: Carga de usuarios normalizados")
        cols_usuarios_norm = [
            "id_usuario", "alias", "fecha_ingreso", "id_ubicacion", "rango_edad",
            "especie_fursona", "interes_principal", "plataforma_principal",
            "es_artista", "mensajes_30d", "reacciones_30d", "eventos_asistidos",
            "comisiones_compradas", "sentimiento_promedio", "ultima_actividad",
            "estatus", "consentimiento_datos"
        ]

        tuplas_usuarios = []
        usuarios_sin_ubicacion = 0
        for row in df_u.to_dict(orient="records"):
            if row.get("consentimiento_datos") == "no":
                id_ubic = None
            else:
                clave = normalizar_clave_ubicacion(row.get("pais"), row.get("estado"), row.get("ciudad"))
                id_ubic = mapa_ubicaciones.get(clave) if clave else None

            if id_ubic is None:
                usuarios_sin_ubicacion += 1

            tuplas_usuarios.append((
                to_db_value(row["id_usuario"]),
                to_db_value(row["alias"]),
                to_db_value(row["fecha_ingreso"]),
                id_ubic,
                to_db_value(row["rango_edad"]),
                to_db_value(row["especie_fursona"]),
                to_db_value(row["interes_principal"]),
                to_db_value(row["plataforma_principal"]),
                bool(row["es_artista"]),
                int(row["mensajes_30d"]),
                int(row["reacciones_30d"]),
                int(row["eventos_asistidos"]),
                int(row["comisiones_compradas"]),
                to_db_value(row["sentimiento_promedio"]),
                to_db_value(row["ultima_actividad"]),
                to_db_value(row["estatus"]),
                to_db_value(row["consentimiento_datos"]),
            ))

        sql_insert_usuarios = f"""
            INSERT INTO usuarios ({', '.join(cols_usuarios_norm)})
            VALUES %s
            ON CONFLICT (id_usuario) DO NOTHING;
        """
        extras.execute_values(cursor, sql_insert_usuarios, tuplas_usuarios, page_size=500)
        logger.log(f"• Usuarios enviados para inserción: {len(tuplas_usuarios)} (con id_ubicacion NULL por privacidad/sin dato: {usuarios_sin_ubicacion})")

        # ----------------------------------------------------------------------
        # PASO C - CARGAR INTERACCIONES CON JSONB EN detalles
        # ----------------------------------------------------------------------
        logger.subheader("Paso C: Carga de interacciones con detalles JSONB")
        cols_interacciones_norm = [
            "id_interaccion", "id_usuario", "id_ubicacion", "timestamp",
            "canal", "tipo", "tema", "sentimiento", "detalles"
        ]

        tuplas_interacciones = []
        inter_sin_ubicacion = 0
        for row in df_i_valid.to_dict(orient="records"):
            clave = normalizar_clave_ubicacion(row.get("pais"), row.get("estado"), row.get("ciudad"))
            id_ubic = mapa_ubicaciones.get(clave) if clave else None

            if id_ubic is None:
                inter_sin_ubicacion += 1

            detalles_dict = construir_detalles_jsonb(row)
            detalles_json = extras.Json(detalles_dict, dumps=lambda d: json.dumps(d, ensure_ascii=False))

            tuplas_interacciones.append((
                to_db_value(row["id_interaccion"]),
                to_db_value(row["id_usuario"]),
                id_ubic,
                to_db_value(row["timestamp"]),
                to_db_value(row["canal"]),
                to_db_value(row["tipo"]),
                to_db_value(row["tema"]),
                to_db_value(row["sentimiento"]),
                detalles_json,
            ))

        sql_insert_interacciones = f"""
            INSERT INTO interacciones ({', '.join(cols_interacciones_norm)})
            VALUES %s
            ON CONFLICT (id_interaccion) DO NOTHING;
        """
        extras.execute_values(cursor, sql_insert_interacciones, tuplas_interacciones, page_size=500)
        logger.log(f"• Interacciones enviadas para inserción: {len(tuplas_interacciones)} (con id_ubicacion NULL: {inter_sin_ubicacion})")

        # Confirmar transacción
        conn.commit()
        logger.log("• Transacción confirmada (COMMIT exitoso).")

        # Verificación final de conteos
        cursor.execute("SELECT COUNT(*) FROM ubicaciones;")
        total_ubicaciones_db = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM usuarios;")
        total_u_db = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM interacciones;")
        total_i_db = cursor.fetchone()[0]

        logger.subheader("Confirmación de carga en PostgreSQL (Esquema Normalizado)")
        logger.log(f"  ✓ Total de registros en tabla 'ubicaciones':   {total_ubicaciones_db}")
        logger.log(f"  ✓ Total de registros en tabla 'usuarios':      {total_u_db}")
        logger.log(f"  ✓ Total de registros en tabla 'interacciones': {total_i_db}")
        logger.log("\n[ÉXITO] ¡Carga al esquema normalizado en Render completada exitosamente!")
        return True

    except Exception as err:
        if conn:
            conn.rollback()
        logger.log(f"[ERROR] Ocurrió un fallo durante la carga a PostgreSQL: {err}")
        return False
    finally:
        if conn:
            conn.close()
            logger.log("• Conexión a PostgreSQL cerrada limpiamente.")


# ==============================================================================
# PIPELINE PRINCIPAL (MAIN)
# ==============================================================================
def main():
    logger = ETLLogger()
    inicio = datetime.now()

    banner = "=" * 80
    logger.log(banner)
    logger.log("        COMMUNITY 360 - PIPELINE ETL REPRODUCIBLE (ESQUEMA NORMALIZADO)")
    logger.log(f"        Inicio: {inicio.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.log(banner)

    path_usuarios = "comunidad_virtual_usuarios.csv"
    path_interacciones = "comunidad_virtual_1000_interacciones.csv"

    if not os.path.exists(path_usuarios) or not os.path.exists(path_interacciones):
        logger.log("[ERROR] No se encontraron los archivos CSV requeridos:")
        logger.log(f"  - {path_usuarios}: {'Existe' if os.path.exists(path_usuarios) else 'FALTA'}")
        logger.log(f"  - {path_interacciones}: {'Existe' if os.path.exists(path_interacciones) else 'FALTA'}")
        sys.exit(1)

    logger.log(f"• Cargando datos crudos desde '{path_usuarios}' y '{path_interacciones}'...")
    df_usuarios = pd.read_csv(path_usuarios, encoding="utf-8-sig")
    df_interacciones = pd.read_csv(path_interacciones, encoding="utf-8-sig")

    stats_global: Dict[str, Any] = {}

    # ETAPA 1
    df_usuarios, df_interacciones, s1 = etapa1_eliminacion_duplicados(df_usuarios, df_interacciones, logger)
    stats_global.update(s1)

    # ETAPA 2
    df_usuarios, df_interacciones, s2 = etapa2_normalizacion_nulos(df_usuarios, df_interacciones, logger)
    stats_global.update(s2)

    # ETAPA 3
    df_usuarios, df_interacciones, s3 = etapa3_estandarizacion_formatos(df_usuarios, df_interacciones, logger)
    stats_global.update(s3)

    # ETAPA 4
    df_usuarios, df_interacciones, s4 = etapa4_validacion_tipos(df_usuarios, df_interacciones, logger)
    stats_global.update(s4)

    # ETAPA 5
    df_interacciones_validas, df_cuarentena, s5 = etapa5_integridad_referencial(df_usuarios, df_interacciones, logger)
    stats_global.update(s5)

    # ETAPA 6
    df_usuarios, df_interacciones_validas, s6 = etapa6_regla_privacidad(df_usuarios, df_interacciones_validas, logger)
    stats_global.update(s6)

    # ETAPA 7
    archivos_generados = etapa7_generacion_archivos(
        df_usuarios, df_interacciones_validas, df_cuarentena, stats_global, logger, output_dir="output"
    )

    # ETAPA 8
    etapa8_cargar_postgresql(df_usuarios, df_interacciones_validas, logger)

    fin = datetime.now()
    duracion = fin - inicio
    logger.log(f"\n{banner}")
    logger.log(f"Pipeline ETL finalizado en {duracion.total_seconds():.2f} segundos.")
    logger.log(banner)

    logger.save_to_file(archivos_generados["bitacora"])


if __name__ == "__main__":
    main()
