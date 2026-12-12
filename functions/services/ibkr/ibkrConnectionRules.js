/**
 * HU 8.1 — Reglas de una conexión con IBKR, sin efectos.
 *
 * Validar, guardar y editar asignaciones aplican las mismas reglas; viven aquí
 * una sola vez para que el servidor no pueda decir cosas distintas según por
 * dónde entre la petición (RN-8.1-E: «el servidor aplica la regla aunque la
 * petición no venga de la pantalla»).
 *
 * @module services/ibkr/ibkrConnectionRules
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T8)
 */

const { DateTime } = require('luxon');
const { ZONA } = require('./ibkrConfig');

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

module.exports = {
  hoyEnZona,
  motivoDeVencimientoInvalido,
  asignacionesQueSePierden,
  conservarAsignaciones,
  validarAsignaciones,
};
