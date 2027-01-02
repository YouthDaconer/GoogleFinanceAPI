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
 * La HU 8.2.3 la amplía a cuatro años en tramos: rango, tramos, bloqueo por
 * último avance y cómo termina una lectura cuando falla un tramo.
 *
 * @module services/ibkr/ibkrConnectionRules
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T8)
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T4)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T5)
 */

const { DateTime } = require('luxon');
const {
  ZONA,
  DIAS_AVISO_VENCIMIENTO,
  DIAS_POR_TRAMO,
  ANOS_DE_HISTORICO,
  DIAS_LECTURA_PROPUESTA,
  BLOQUEO_LECTURA_MS,
  CAUSAS_ACCION_EN_IBKR,
  CAUSAS_DE_LECTURA,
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
 * Las fechas «desde» que se pueden elegir (RN-8.2-B): del 1 de enero de cuatro
 * años antes a hoy, con hoy − 90 propuesto.
 *
 * El año se toma de *ayer* (DT-7): el 1 de enero en Nueva York, un usuario
 * cuyo día todavía es el 31 de diciembre ve el rango del año anterior, y el
 * servidor no debe rechazarle una fecha que su pantalla le ofreció.
 *
 * @param {string} hoy - `YYYY-MM-DD` en la zona del proyecto.
 * @returns {{min: string, max: string, propuesta: string}}
 */
function rangoDeLectura(hoy) {
  const base = DateTime.fromISO(hoy, { zone: ZONA });
  const anoMinimo = base.minus({ days: 1 }).year - ANOS_DE_HISTORICO;
  return {
    min: DateTime.fromObject({ year: anoMinimo, month: 1, day: 1 }, { zone: ZONA }).toISODate(),
    max: hoy,
    propuesta: base.minus({ days: DIAS_LECTURA_PROPUESTA }).toISODate(),
  };
}

/**
 * ¿Es válida la fecha «desde»? (RN-8.2-B)
 *
 * Por arriba se deja un día de holgura, como con el vencimiento: el servidor
 * cuenta en Nueva York y la pantalla en la fecha del navegador.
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
  if (desde < min) {
    return `La fecha «desde» no puede ser anterior al ${min}`;
  }
  if (fecha > DateTime.fromISO(max, { zone: ZONA }).plus({ days: 1 })) {
    return 'La fecha «desde» no puede ser posterior a hoy';
  }
  return null;
}

/**
 * El último día que una lectura puede traer: ayer, porque IBKR publica las
 * operaciones al cierre (T+1, RN-8.2-B).
 *
 * @param {string} hoy - `YYYY-MM-DD` en la zona del proyecto.
 * @returns {string}
 */
function ultimoDiaPublicado(hoy) {
  return DateTime.fromISO(hoy, { zone: ZONA }).minus({ days: 1 }).toISODate();
}

/**
 * Los tramos de una lectura (RN-8.2-C, DT-1): de hasta 365 días contando los
 * dos extremos, consecutivos, sin huecos ni solapes, del más antiguo al más
 * reciente.
 *
 * Si «desde» es posterior a «hasta» (se eligió hoy y IBKR solo publica hasta
 * ayer), se lee el último día publicado y no se guarda nada anterior a
 * «desde» (DT-7).
 *
 * Ningún tramo termina en sábado (ver `SABADO`): ese tramo acaba el
 * viernes y el siguiente empieza el sábado. Un tramo que sería solo un sábado
 * sobra si hay otros antes; si es el único, se lee el viernes, como en DT-7.
 *
 * @param {string} desde - `YYYY-MM-DD`
 * @param {string} hasta - `YYYY-MM-DD`, último día publicado.
 * @returns {Array<{desde: string, hasta: string}>}
 */
function tramosDeLectura(desde, hasta) {
  if (desde > hasta) return [viernesSiEsSabado({ desde: hasta, hasta })];
  const fin = DateTime.fromISO(hasta, { zone: ZONA });
  const tramos = [];
  let inicio = DateTime.fromISO(desde, { zone: ZONA });
  while (inicio <= fin) {
    let ultimo = DateTime.min(inicio.plus({ days: DIAS_POR_TRAMO - 1 }), fin);
    if (ultimo.weekday === SABADO) {
      if (ultimo.equals(inicio)) {
        if (tramos.length === 0) tramos.push(viernesSiEsSabado({ desde: inicio.toISODate(), hasta: inicio.toISODate() }));
        break;
      }
      ultimo = ultimo.minus({ days: 1 });
    }
    tramos.push({ desde: inicio.toISODate(), hasta: ultimo.toISODate() });
    inicio = ultimo.plus({ days: 1 });
  }
  return tramos;
}

/**
 * IBKR responde 1003 («Statement is not available») a todo periodo que
 * termina en sábado, aunque la cuenta tenga operaciones en él (probado con la
 * cuenta del PO el 2026-12-31: 2025-06-28 → 2026-06-27 y 2025-07-05 →
 * 2026-07-04 dan 1003; los mismos periodos terminados en viernes, o uno que
 * empieza en sábado y termina otro día, devuelven las operaciones). Terminar
 * en domingo funciona. Por eso, al partir la lectura, ningún tramo acaba en
 * sábado (ver `tramosDeLectura`).
 */
const SABADO = 6;

/**
 * Un tramo de un solo sábado pasa al viernes anterior. No se guarda nada
 * anterior a «desde» (DT-7), así que solo cambia lo que se pide a IBKR.
 *
 * @param {{desde: string, hasta: string}} tramo
 * @returns {{desde: string, hasta: string}}
 */
function viernesSiEsSabado(tramo) {
  const dia = DateTime.fromISO(tramo.hasta, { zone: ZONA });
  if (dia.weekday !== SABADO) return tramo;
  const viernes = dia.minus({ days: 1 }).toISODate();
  return { desde: viernes, hasta: viernes };
}

/**
 * ¿Hay una lectura en curso que bloquea otra? (RN-8.2-C, DT-3)
 *
 * Cada tramo renueva `heartbeatAt`; una lectura que deja de avanzar durante
 * 6 minutos se da por interrumpida y deja leer de nuevo. Las lecturas de la
 * HU 8.2.1 no tienen `heartbeatAt`: cuentan desde `requestedAt`.
 *
 * @param {{status?: string, requestedAt?: string, heartbeatAt?: string|null}|null} lectura
 * @param {number} ahora - ms
 * @returns {boolean}
 */
function lecturaEnCurso(lectura, ahora) {
  if (!lectura || !LECTURA_EN_CURSO.includes(lectura.status)) return false;
  const ultimoAvance = Date.parse(lectura.heartbeatAt || lectura.requestedAt);
  return Number.isFinite(ultimoAvance) && ahora - ultimoAvance < BLOQUEO_LECTURA_MS;
}

/**
 * Causas que, en el primer tramo, dejan la lectura «rechazada»: IBKR no dio
 * acceso o la consulta no cumple RN-8.2-D. No se leyó nada y volver a leer no
 * lo arregla: hay que hacer algo en IBKR o en la conexión (RN-8.2-H).
 */
const CAUSAS_DE_RECHAZO = new Set([
  ...CAUSAS_ACCION_EN_IBKR,
  CAUSAS_DE_LECTURA.formatoNoXml,
  CAUSAS_DE_LECTURA.consultaIncompleta,
  CAUSAS_DE_LECTURA.agrupadaPorOrden,
  CAUSAS_DE_LECTURA.periodoInsuficiente,
  CAUSAS_DE_LECTURA.formatoDeFecha,
  CAUSAS_DE_LECTURA.conexionNoUtilizable,
]);

/**
 * Cómo termina una lectura cuando falla un tramo (RN-8.2-H, RN-8.2.3-A, DT-6).
 *
 * - `fallida` («rechazada»): en el primer tramo, por una causa de rechazo.
 * - `incompleta`: en cualquier otro caso. Se conservan los tramos anteriores,
 *   y si falló el primero por algo pasajero (IBKR ocupado, sin respuesta), se
 *   puede volver a leer más tarde.
 *
 * @param {string} causa
 * @param {number} chunkIndex - Tramo que falló, desde 0.
 * @returns {'fallida'|'incompleta'}
 */
function desenlaceDelFallo(causa, chunkIndex) {
  return chunkIndex === 0 && CAUSAS_DE_RECHAZO.has(causa) ? 'fallida' : 'incompleta';
}

/** «Statement is not available»: IBKR no tiene extracto de ese periodo. */
const CODIGO_SIN_EXTRACTO = 1003;

/**
 * Si un tramo sin extracto se salta en vez de cerrar la lectura (T20).
 *
 * IBKR responde 1003 a un tramo que cae entero antes de la apertura de la
 * cuenta. Un tramo que solo empieza antes devuelve lo que hay (probado con la
 * cuenta del PO el 2026-12-14: 2023 → 1003; 2024 → la primera operación del
 * 2024-06-28). Así que, mientras no se haya leído ningún tramo, el 1003
 * significa «la cuenta aún no existía»: se pasa al siguiente.
 *
 * IBKR también responde 1003 a un periodo que termina en sábado, aunque haya
 * operaciones (probado el 2026-12-31 con la misma cuenta). Saltarlo perdía
 * un año sin avisar y la lectura quedaba «terminada».
 * Ya no ocurre porque ningún tramo termina en sábado (`tramosDeLectura`).
 *
 * Después de un tramo leído, o en el último tramo, el 1003 cierra la lectura
 * como siempre: la cuenta ya existía y el hueco sería un fallo de IBKR.
 *
 * @param {number|null} codigoIbkr
 * @param {{chunkIndex: number, readUntil?: string|null}} lectura
 * @param {number} totalDeTramos
 * @returns {boolean}
 */
function saltarTramoSinExtracto(codigoIbkr, lectura, totalDeTramos) {
  return codigoIbkr === CODIGO_SIN_EXTRACTO
    && !lectura.readUntil
    && lectura.chunkIndex < totalDeTramos - 1;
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
  ultimoDiaPublicado,
  tramosDeLectura,
  lecturaEnCurso,
  desenlaceDelFallo,
  saltarTramoSinExtracto,
  cuentasNuevas,
};
