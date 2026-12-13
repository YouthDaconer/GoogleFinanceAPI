/**
 * HU 8.1 — Reglas de una conexión con IBKR, sin efectos.
 *
 * Validar, guardar y editar asignaciones aplican las mismas reglas; viven aquí
 * una sola vez para que el servidor no pueda decir cosas distintas según por
 * dónde entre la petición (RN-8.1-E: «el servidor aplica la regla aunque la
 * petición no venga de la pantalla»).
 *
 * La HU 8.2.1 añade las reglas de la lectura: estado de la conexión en el
 * servidor, rango de la fecha «desde», una lectura a la vez y cuentas nuevas.
 *
 * @module services/ibkr/ibkrConnectionRules
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T8)
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T4)
 */

const { DateTime } = require('luxon');
const {
  ZONA,
  DIAS_AVISO_VENCIMIENTO,
  DIAS_MAXIMOS_LECTURA,
  DIAS_LECTURA_PROPUESTA,
  BLOQUEO_LECTURA_MS,
} = require('./ibkrConfig');

const FORMATO_FECHA = /^\d{4}-\d{2}-\d{2}$/;

/**
 * Hoy, en la zona del proyecto.
 *
 * @param {Date} [ahora]
 * @returns {string} `YYYY-MM-DD`
 */
function hoyEnZona(ahora = new Date()) {
  return DateTime.fromJSDate(ahora, { zone: ZONA }).toISODate();
}

/**
 * ¿Es válida la fecha de vencimiento declarada? (RN-8.1-G)
 *
 * La pantalla ofrece de mañana a 1 año, en la fecha del navegador. El servidor
 * cuenta en Nueva York y deja un día de holgura a cada lado: un usuario cuyo
 * día ya cambió y el de Nueva York todavía no (o al revés) no debe ver
 * rechazada una fecha que su pantalla le ofreció.
 *
 * @param {unknown} expiresOn
 * @param {string} hoy - `YYYY-MM-DD` en la zona del proyecto.
 * @returns {string|null} El motivo del rechazo, o `null` si es válida.
 */
function motivoDeVencimientoInvalido(expiresOn, hoy) {
  if (typeof expiresOn !== 'string' || !FORMATO_FECHA.test(expiresOn)) {
    return 'La fecha de vencimiento debe tener el formato AAAA-MM-DD';
  }
  const fecha = DateTime.fromISO(expiresOn, { zone: ZONA });
  if (!fecha.isValid) {
    return 'La fecha de vencimiento no es válida';
  }
  const base = DateTime.fromISO(hoy, { zone: ZONA });
  if (fecha < base) {
    return 'El vencimiento debe ser como mínimo mañana';
  }
  if (fecha > base.plus({ years: 1, days: 1 })) {
    return 'El vencimiento no puede superar 1 año';
  }
  return null;
}

/**
 * Las asignaciones de una conexión que se pierden porque su cuenta de IBKR ya
 * no viene en la consulta (Escenario 8).
 *
 * @param {Array<{accountId: string, portfolioAccountId: string|null}>} actuales
 * @param {string[]} cuentasNuevas
 * @returns {Array<{accountId: string, portfolioAccountId: string}>}
 */
function asignacionesQueSePierden(actuales, cuentasNuevas) {
  return (actuales || [])
    .filter((cuenta) => cuenta.portfolioAccountId && !cuentasNuevas.includes(cuenta.accountId));
}

/**
 * Las asignaciones de la conexión, llevadas a las cuentas de una nueva
 * validación: se conservan las de las cuentas que siguen; las nuevas quedan
 * sin asignar.
 *
 * @param {Array<{accountId: string, portfolioAccountId: string|null}>} actuales
 * @param {string[]} cuentasNuevas
 * @returns {Array<{accountId: string, portfolioAccountId: string|null}>}
 */
function conservarAsignaciones(actuales, cuentasNuevas) {
  const porCuenta = new Map((actuales || []).map((cuenta) => [cuenta.accountId, cuenta.portfolioAccountId]));
  return cuentasNuevas.map((accountId) => ({ accountId, portfolioAccountId: porCuenta.get(accountId) || null }));
}

/**
 * Comprueba unas asignaciones contra todas las conexiones del usuario
 * (RN-8.1-E, Escenario 5).
 *
 * @param {object} params
 * @param {string[]} params.cuentasIbkr - Cuentas de la validación o de la conexión.
 * @param {unknown} params.asignaciones - Lo que llega de la petición:
 *   `[{accountId, portfolioAccountId|null}]`.
 * @param {Set<string>} params.cuentasDePortafolioActivas - Ids de las cuentas de
 *   portafolio activas del usuario.
 * @param {Array<{accounts: Array<{accountId: string, portfolioAccountId: string|null}>}>} params.otrasConexiones
 * @returns {{errores: string[], cuentas: Array<{accountId: string, portfolioAccountId: string|null}>}}
 */
function validarAsignaciones({ cuentasIbkr, asignaciones, cuentasDePortafolioActivas, otrasConexiones }) {
  const errores = [];

  if (!Array.isArray(asignaciones)) {
    return { errores: ['Las asignaciones deben ser una lista'], cuentas: [] };
  }

  const pedidas = new Map();
  for (const asignacion of asignaciones) {
    const accountId = asignacion && asignacion.accountId;
    const portfolioAccountId = (asignacion && asignacion.portfolioAccountId) || null;
    if (typeof accountId !== 'string' || !cuentasIbkr.includes(accountId)) {
      errores.push(`La cuenta de IBKR ${accountId} no viene en la consulta`);
      continue;
    }
    if (pedidas.has(accountId)) {
      errores.push(`La cuenta de IBKR ${accountId} aparece dos veces`);
      continue;
    }
    if (portfolioAccountId !== null && typeof portfolioAccountId !== 'string') {
      errores.push(`La cuenta de portafolio de ${accountId} no es válida`);
      continue;
    }
    pedidas.set(accountId, portfolioAccountId);
  }

  const usadasEnOtras = new Set();
  const ibkrEnOtras = new Set();
  for (const conexion of otrasConexiones || []) {
    for (const cuenta of conexion.accounts || []) {
      if (cuenta.portfolioAccountId) {
        usadasEnOtras.add(cuenta.portfolioAccountId);
        ibkrEnOtras.add(cuenta.accountId);
      }
    }
  }

  const destinos = new Set();
  for (const [accountId, portfolioAccountId] of pedidas) {
    if (!portfolioAccountId) continue;
    if (ibkrEnOtras.has(accountId)) {
      errores.push(`La cuenta de IBKR ${accountId} ya está sincronizada en otra conexión`);
    }
    if (!cuentasDePortafolioActivas.has(portfolioAccountId)) {
      errores.push(`La cuenta de portafolio ${portfolioAccountId} no existe o no está activa`);
    } else if (usadasEnOtras.has(portfolioAccountId)) {
      errores.push(`La cuenta de portafolio ${portfolioAccountId} ya está vinculada en otra conexión`);
    } else if (destinos.has(portfolioAccountId)) {
      errores.push(`La cuenta de portafolio ${portfolioAccountId} no puede recibir dos cuentas de IBKR`);
    }
    destinos.add(portfolioAccountId);
  }

  if (destinos.size === 0) {
    errores.push('Asigna al menos una cuenta de IBKR a una cuenta de portafolio');
  }

  const cuentas = cuentasIbkr.map((accountId) => ({ accountId, portfolioAccountId: pedidas.get(accountId) || null }));
  return { errores, cuentas };
}

/** Estados de una lectura que todavía no terminó. */
const LECTURA_EN_CURSO = ['enCola', 'leyendo'];

/**
 * Estado de una conexión para el servidor (RN-8.1-H, RN-8.2-J). Es el mismo
 * orden que la pantalla (`lib/ibkrConnection.ts`), sin el plan: el plan lo
 * comprueba antes `validateFeatureAccess`.
 *
 * Un *token* rechazado por IBKR (1012, 1015) deja la conexión en «requiere
 * renovar» igual que un vencimiento (RN-8.2.1-C, DT-5).
 *
 * @param {{expiresOn: string, accounts?: Array<{portfolioAccountId: string|null}>, tokenRejectedAt?: string|null}} conexion
 * @param {object} params
 * @param {string} params.hoy - `YYYY-MM-DD` en la zona del proyecto.
 * @param {Set<string>} params.cuentasActivas - Cuentas de portafolio activas del usuario.
 * @returns {'requiereRenovar'|'porVencer'|'sinCuentas'|'activa'}
 */
function estadoDeConexion(conexion, { hoy, cuentasActivas }) {
  if (conexion.tokenRejectedAt) return 'requiereRenovar';
  const vence = DateTime.fromISO(String(conexion.expiresOn || ''), { zone: ZONA });
  const dias = vence.isValid
    ? Math.round(vence.diff(DateTime.fromISO(hoy, { zone: ZONA }), 'days').days)
    : null;
  if (dias !== null && dias < 0) return 'requiereRenovar';
  if (dias !== null && dias <= DIAS_AVISO_VENCIMIENTO) return 'porVencer';
  const asignadas = (conexion.accounts || [])
    .filter((cuenta) => cuenta.portfolioAccountId && cuentasActivas.has(cuenta.portfolioAccountId));
  if (asignadas.length === 0) return 'sinCuentas';
  return 'activa';
}

/**
 * ¿Se puede leer o ver lo leído? Solo activa o por vencer (RN-8.2-J).
 *
 * @param {string} estado
 * @returns {boolean}
 */
function esUtilizable(estado) {
  return estado === 'activa' || estado === 'porVencer';
}

/**
 * Las fechas «desde» que se pueden elegir (RN-8.2.1-A).
 *
 * @param {string} hoy - `YYYY-MM-DD` en la zona del proyecto.
 * @returns {{min: string, max: string, propuesta: string}}
 */
function rangoDeLectura(hoy) {
  const base = DateTime.fromISO(hoy, { zone: ZONA });
  return {
    min: base.minus({ days: DIAS_MAXIMOS_LECTURA }).toISODate(),
    max: hoy,
    propuesta: base.minus({ days: DIAS_LECTURA_PROPUESTA }).toISODate(),
  };
}

/**
 * ¿Es válida la fecha «desde»? (RN-8.2.1-A)
 *
 * La pantalla ofrece el rango en la fecha del navegador; el servidor cuenta en
 * Nueva York y deja un día de holgura a cada lado, como con el vencimiento.
 *
 * @param {unknown} desde
 * @param {string} hoy
 * @returns {string|null} El motivo del rechazo, o `null` si es válida.
 */
function motivoDeFechaDesdeInvalida(desde, hoy) {
  if (typeof desde !== 'string' || !FORMATO_FECHA.test(desde)) {
    return 'La fecha «desde» debe tener el formato AAAA-MM-DD';
  }
  const fecha = DateTime.fromISO(desde, { zone: ZONA });
  if (!fecha.isValid) {
    return 'La fecha «desde» no es válida';
  }
  const { min, max } = rangoDeLectura(hoy);
  if (fecha < DateTime.fromISO(min, { zone: ZONA }).minus({ days: 1 })) {
    return `La fecha «desde» no puede ser anterior a ${DIAS_MAXIMOS_LECTURA} días`;
  }
  if (fecha > DateTime.fromISO(max, { zone: ZONA }).plus({ days: 1 })) {
    return 'La fecha «desde» no puede ser posterior a hoy';
  }
  return null;
}

/**
 * ¿Hay una lectura en curso que bloquea otra? Una lectura sin terminar deja
 * de bloquear a los 2 minutos (RN-8.2.1-B): algo la interrumpió.
 *
 * @param {{status?: string, requestedAt?: string}|null} lectura
 * @param {number} ahora - ms
 * @returns {boolean}
 */
function lecturaEnCurso(lectura, ahora) {
  if (!lectura || !LECTURA_EN_CURSO.includes(lectura.status)) return false;
  const pedida = Date.parse(lectura.requestedAt);
  return Number.isFinite(pedida) && ahora - pedida < BLOQUEO_LECTURA_MS;
}

/**
 * Cuentas de la consulta que la conexión no conoce: quedan sin asignar y no
 * se leen hasta que el usuario decida (RN-8.2.1-E).
 *
 * @param {Array<{accountId: string}>} cuentasDeLaConexion
 * @param {string[]} cuentasDeLaConsulta
 * @returns {string[]}
 */
function cuentasNuevas(cuentasDeLaConexion, cuentasDeLaConsulta) {
  const conocidas = new Set((cuentasDeLaConexion || []).map((cuenta) => cuenta.accountId));
  return (cuentasDeLaConsulta || []).filter((cuenta) => !conocidas.has(cuenta));
}

module.exports = {
  hoyEnZona,
  motivoDeVencimientoInvalido,
  asignacionesQueSePierden,
  conservarAsignaciones,
  validarAsignaciones,
  LECTURA_EN_CURSO,
  estadoDeConexion,
  esUtilizable,
  rangoDeLectura,
  motivoDeFechaDesdeInvalida,
  lecturaEnCurso,
  cuentasNuevas,
};
