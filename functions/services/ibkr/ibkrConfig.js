/**
 * HU 8.1 — Constantes de la conexión con el Flex Web Service de IBKR.
 *
 * Todo lo que depende de IBKR (direcciones, límites, códigos de error) vive
 * aquí y sólo aquí: las historias 8.2.x usan el mismo cliente y no deben
 * repetir ninguno de estos valores.
 *
 * @module services/ibkr/ibkrConfig
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T1)
 * @see platform-docs/architecture/FEAT-IBKR-001-sincronizacion-operaciones-ibkr-design.md §3
 */

/** Servicio Flex: `SendRequest` y `GetStatement` cuelgan de esta base. */
const FLEX_BASE_URL = 'https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService';

/** Versión del protocolo Flex que se pide en cada llamada. */
const FLEX_VERSION = '3';

/**
 * IBKR rechaza las peticiones sin `User-Agent`. Es genérico a propósito: no
 * identifica a ningún usuario ni a ningún entorno.
 */
const USER_AGENT = 'Portastock/1.0';

/** Tope de espera del informe en generación (RN-8.1-D, código 1019). */
const ESPERA_MAXIMA_INFORME_MS = 60 * 1000;

/** Tiempo máximo de cada petición individual a IBKR. */
const TIEMPO_POR_PETICION_MS = 20 * 1000;

/**
 * DT-7: ruta del relevo en la API de AWS. IBKR rechaza (403) las peticiones
 * que salen de Cloud Run; las del relevo, no.
 */
const RUTA_RELEVO = '/v2/ibkr/flex';

/**
 * Lo que el relevo puede tardar además de la petición a IBKR (arranque en
 * frío de la Lambda, ida y vuelta). La Lambda y API Gateway cortan a los 30 s.
 */
const MARGEN_DEL_RELEVO_MS = 9 * 1000;

/** Pausa entre `SendRequest` y la primera consulta del informe. */
const PRIMERA_PAUSA_MS = 2 * 1000;

/**
 * Pausa entre consultas del informe mientras IBKR responde 1019. Con 7 s, en
 * los 60 s de espera caben 9 consultas: con el `SendRequest`, 10 peticiones,
 * justo el límite por minuto de IBKR.
 */
const PAUSA_ENTRE_CONSULTAS_MS = 7 * 1000;

/** Límites de IBKR por *token* (FEAT-IBKR-001 §3). */
const LIMITE_PETICIONES_POR_MINUTO = 10;
const VENTANA_MINUTO_MS = 60 * 1000;
const SEPARACION_MINIMA_MS = 1000;

/**
 * Cuánto vale una validación sin guardar. Pasado este tiempo, Guardar pide
 * validar de nuevo: el *token* cifrado de la validación no se conserva más.
 */
const VALIDEZ_VALIDACION_MS = 30 * 60 * 1000;

/** Días antes del vencimiento en que empieza el aviso (RN-8.1-G). */
const DIAS_AVISO_VENCIMIENTO = 15;

/**
 * HU 8.2.3 — Lectura de operaciones en tramos (RN-8.2-B, RN-8.2-C).
 *
 * - IBKR entrega como máximo 365 días por petición (`fd`/`td`): la lectura se
 *   pide en tramos de 365 días contando los dos extremos.
 * - El histórico disponible son 4 años calendario más el actual: la fecha
 *   «desde» va del 1 de enero de cuatro años antes a hoy, con hoy − 90
 *   propuesto.
 * - Una lectura deja de bloquear 6 minutos después de su último avance (DT-3):
 *   más que los 300 s que puede durar un tramo en el *worker*.
 * - Entre peticiones de una lectura se espera cupo del presupuesto por *token*
 *   hasta 70 s (DT-4): algo más que el minuto de la ventana de IBKR.
 */
const DIAS_POR_TRAMO = 365;
const ANOS_DE_HISTORICO = 4;
const DIAS_LECTURA_PROPUESTA = 90;
const BLOQUEO_LECTURA_MS = 6 * 60 * 1000;
const ESPERA_MAXIMA_CUPO_MS = 70 * 1000;

/** Operaciones por página de la vista «Operaciones leídas de IBKR». */
const TAMANO_PAGINA = 50;

/** Escrituras por lote de Firestore (estándar §4.10). */
const TAMANO_LOTE = 500;

/**
 * Por qué una lectura no guardó nada, además de las causas de IBKR
 * (`CODIGOS_POR_CAUSA`). La pantalla traduce cada una con su qué hacer.
 */
const CAUSAS_DE_LECTURA = {
  formatoNoXml: 'formatoNoXml',
  consultaIncompleta: 'consultaIncompleta',
  agrupadaPorOrden: 'agrupadaPorOrden',
  periodoInsuficiente: 'periodoInsuficiente',
  formatoDeFecha: 'formatoDeFecha',
  conexionNoUtilizable: 'conexionNoUtilizable',
  sinPlan: 'sinPlan',
  errorInterno: 'errorInterno',
  /** HU 8.4.1 (DT-4): el servicio de cotizaciones no respondió al comprobar los activos. */
  cotizacionesNoDisponibles: 'cotizacionesNoDisponibles',
};

/** Zona de las fechas del proyecto (estándar §4.10). */
const ZONA = 'America/New_York';

/**
 * Llave de Cloud KMS que cifra los *tokens*. No es un secreto: es el nombre
 * del recurso, y sólo la cuenta de servicio de las funciones puede usarla.
 */
const KMS_UBICACION = 'us-central1';
const KMS_LLAVERO = 'portastock';
const KMS_LLAVE = 'ibkr-token';

/**
 * @returns {string} Nombre completo de la llave KMS en el proyecto actual.
 */
function nombreDeLlaveKms() {
  const proyecto = process.env.GCLOUD_PROJECT || process.env.GOOGLE_CLOUD_PROJECT || 'portafolio-inversiones';
  return `projects/${proyecto}/locations/${KMS_UBICACION}/keyRings/${KMS_LLAVERO}/cryptoKeys/${KMS_LLAVE}`;
}

/**
 * Causas de rechazo de IBKR y sus códigos (RN-8.1-D).
 *
 * Las de `ACCION_EN_IBKR` las corrige el usuario en IBKR (Escenario 2); las de
 * `ESPERAR` se resuelven intentándolo en unos minutos (Escenario 4).
 */
const CODIGOS_POR_CAUSA = {
  tokenVencido: [1012],
  tokenInvalido: [1015],
  consultaInvalida: [1014],
  restriccionIp: [1013],
  cuentaInactiva: [1011],
  demasiadasPeticiones: [1018],
  demasiadosIntentos: [1025],
  ibkrNoDisponible: [1001, 1003, 1004, 1009, 1021],
  informeEnGeneracion: [1019],
};

const CAUSAS_ACCION_EN_IBKR = ['tokenVencido', 'tokenInvalido', 'consultaInvalida', 'restriccionIp', 'cuentaInactiva'];

const CAUSAS_ESPERAR = ['demasiadasPeticiones', 'demasiadosIntentos', 'ibkrNoDisponible', 'informeEnGeneracion'];

/**
 * Mensaje de respaldo, en español, de cada causa. La pantalla muestra el suyo
 * traducido a partir de la causa; éste es el que viaja en el `HttpsError`.
 */
const MENSAJES_POR_CAUSA = {
  tokenVencido: 'El token de IBKR venció. Genera uno nuevo en IBKR y vuelve a validar.',
  tokenInvalido: 'IBKR no reconoce el token: es inválido o fue reemplazado por uno más reciente.',
  consultaInvalida: 'IBKR no encuentra esa consulta Flex. Revisa el número de consulta.',
  restriccionIp: 'El token está restringido a una dirección IP. Genera uno sin restricción de IP.',
  cuentaInactiva: 'La cuenta de IBKR asociada al token está inactiva.',
  demasiadasPeticiones: 'IBKR recibió demasiadas peticiones con este token. Inténtalo en unos minutos.',
  demasiadosIntentos: 'IBKR bloqueó temporalmente el token por demasiados intentos fallidos. Inténtalo en unos minutos.',
  ibkrNoDisponible: 'IBKR no respondió. Inténtalo en unos minutos.',
  informeEnGeneracion: 'IBKR no terminó de generar el informe a tiempo. Inténtalo en unos minutos.',
};

/**
 * La causa de un código de error de IBKR. Un código que no está en la tabla se
 * trata como «IBKR no disponible»: nunca se inventa una causa que el usuario
 * pueda corregir.
 *
 * @param {number|null} codigo
 * @returns {string}
 */
function causaDeCodigo(codigo) {
  const encontrada = Object.entries(CODIGOS_POR_CAUSA).find(([, codigos]) => codigos.includes(codigo));
  return encontrada ? encontrada[0] : 'ibkrNoDisponible';
}

module.exports = {
  FLEX_BASE_URL,
  FLEX_VERSION,
  USER_AGENT,
  ESPERA_MAXIMA_INFORME_MS,
  TIEMPO_POR_PETICION_MS,
  RUTA_RELEVO,
  MARGEN_DEL_RELEVO_MS,
  PRIMERA_PAUSA_MS,
  PAUSA_ENTRE_CONSULTAS_MS,
  LIMITE_PETICIONES_POR_MINUTO,
  VENTANA_MINUTO_MS,
  SEPARACION_MINIMA_MS,
  VALIDEZ_VALIDACION_MS,
  DIAS_AVISO_VENCIMIENTO,
  DIAS_POR_TRAMO,
  ANOS_DE_HISTORICO,
  DIAS_LECTURA_PROPUESTA,
  BLOQUEO_LECTURA_MS,
  ESPERA_MAXIMA_CUPO_MS,
  TAMANO_PAGINA,
  TAMANO_LOTE,
  CAUSAS_DE_LECTURA,
  ZONA,
  nombreDeLlaveKms,
  CODIGOS_POR_CAUSA,
  CAUSAS_ACCION_EN_IBKR,
  CAUSAS_ESPERAR,
  MENSAJES_POR_CAUSA,
  causaDeCodigo,
};
