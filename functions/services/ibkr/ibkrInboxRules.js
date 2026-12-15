/**
 * HU 8.3.1 — Reglas de la Bandeja de operaciones.
 *
 * Una fila de la bandeja es una operación leída de IBKR
 * (`ibkrReads/{connectionId}/trades/{tradeId}`), no una copia (DT-1):
 *
 * | La operación tiene…                                   | En la bandeja         |
 * |-------------------------------------------------------|-----------------------|
 * | `status: 'requiereRevision'`                          | Pendientes            |
 * | `decision.state` `vigente` o `reemplazadaPorIbkr`     | Resueltas             |
 *
 * - Descartar deja la operación `descartada` y guarda la decisión con quién,
 *   cuándo y qué (RN-8.3-B, RN-8.3-F). Los motivos se conservan.
 * - Deshacer la devuelve a su estado anterior a la decisión; repetirlo no tiene
 *   efecto (RN-8.3-G, DT-6).
 * - Una relectura compara la huella de los datos de IBKR: si cambió, la
 *   decisión se deshace o queda reemplazada (RN-8.3-I, DT-7, DT-8).
 * - La bandeja es genérica en el contrato de la fila (`origin`, `reasons`,
 *   `decision`): un canal nuevo aporta filas con esa misma forma (RN-8.3-B).
 *
 * Son funciones puras: las usan el *worker* al guardar y las acciones de la
 * callable. Ninguna toca transacciones, activos ni saldos (RN-8.3-H).
 *
 * @module services/ibkr/ibkrInboxRules
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/refinamiento.md (T1)
 */

const crypto = require('crypto');
const { ESTADOS, clasificacionDe } = require('./ibkrTradeClassification');

/** Los datos que trae IBKR de una operación, en el formato único (DT-8). */
const CAMPOS_DE_IBKR = Object.freeze([
  'tradeId', 'orderId', 'executionId', 'accountId', 'symbol', 'conid', 'isin', 'listingExchange',
  'assetClass', 'tradeDate', 'tradeTime', 'side', 'quantity', 'price', 'currency', 'commission',
  'commissionCurrency', 'originalTradeId',
]);

/** Acciones de la bandeja. La 8.3.2 y la 8.3.3 suman las suyas. */
const ACCIONES = Object.freeze({ descartar: 'descartar' });

/** Estados de una decisión. */
const ESTADOS_DE_DECISION = Object.freeze({
  /** Rige: se ve en Resueltas con Deshacer. */
  vigente: 'vigente',
  /** IBKR cambió la operación y ya no requiere revisión: se ve sin Deshacer. */
  reemplazadaPorIbkr: 'reemplazadaPorIbkr',
  /** El usuario la deshizo: solo traza. */
  deshecha: 'deshecha',
  /** IBKR cambió la operación y sigue requiriendo revisión: solo traza. */
  deshechaPorIbkr: 'deshechaPorIbkr',
});

/** Las decisiones que se ven en Resueltas. */
const DECISIONES_RESUELTAS = Object.freeze([ESTADOS_DE_DECISION.vigente, ESTADOS_DE_DECISION.reemplazadaPorIbkr]);

/** Notas de una fila pendiente. */
const NOTAS = Object.freeze({ ibkrCambio: 'ibkrCambio' });

/** Canal de las filas de IBKR (RN-8.3-B). */
const CANAL_IBKR = 'ibkr';

/**
 * Huella de los datos de IBKR de una operación. Cambia si cambia cualquiera de
 * ellos, y no depende del estado, los motivos ni los campos de orden (DT-8).
 * Los montos van tal cual, sin redondear.
 *
 * @param {object} operacion
 * @returns {string} SHA-256 en hexadecimal.
 */
function huellaDeOperacion(operacion) {
  const datos = CAMPOS_DE_IBKR.map((campo) => (operacion[campo] === undefined ? null : operacion[campo]));
  return crypto.createHash('sha256').update(JSON.stringify(datos)).digest('hex');
}

/**
 * @param {object|null|undefined} decision
 * @returns {boolean}
 */
function esVigente(decision) {
  return Boolean(decision) && decision.state === ESTADOS_DE_DECISION.vigente;
}

/**
 * Lo que se guarda al releer una operación (RN-8.3-I).
 *
 * - Sin decisión vigente: la operación tal como llega, conservando la decisión
 *   visible y la traza. La nota «IBKR cambió» sigue mientras siga pendiente.
 * - Con decisión vigente y los mismos datos: no cambia nada de lo decidido.
 * - Con decisión vigente y datos distintos:
 *   - si sigue requiriendo revisión, la decisión se deshace y vuelve a
 *     Pendientes con «IBKR cambió esta operación»;
 *   - si no, toma el estado nuevo (`lista`, o `noCompatible` si cambió el tipo
 *     de activo, DT-7) y la decisión queda «reemplazada por IBKR».
 *
 * @param {object|null} existente - El documento guardado, o `null` si es nueva.
 * @param {object} nueva - La operación leída, ya clasificada (`status`, `reasons`).
 * @param {string} ahora - ISO de la lectura.
 * @returns {object} Los campos de la bandeja a guardar junto con `nueva`.
 */
function fusionarRelectura(existente, nueva, ahora) {
  const dataHash = huellaDeOperacion(nueva);
  const base = { ...nueva, dataHash };
  if (!existente) return { ...base, decision: null, decisionLog: [], reviewNote: null };

  const decision = existente.decision || null;
  const decisionLog = existente.decisionLog || [];

  if (!esVigente(decision)) {
    const reviewNote = nueva.status === ESTADOS.requiereRevision ? (existente.reviewNote || null) : null;
    return { ...base, decision, decisionLog, reviewNote };
  }

  // DT-8: las operaciones leídas antes de esta HU no tienen huella guardada.
  const huellaAnterior = existente.dataHash || huellaDeOperacion(existente);
  if (huellaAnterior === dataHash) {
    return { ...base, status: existente.status, decision, decisionLog, reviewNote: existente.reviewNote || null };
  }

  if (nueva.status === ESTADOS.requiereRevision) {
    return {
      ...base,
      decision: null,
      decisionLog: [...decisionLog, { ...decision, state: ESTADOS_DE_DECISION.deshechaPorIbkr, endedAt: ahora }],
      reviewNote: NOTAS.ibkrCambio,
    };
  }
  return {
    ...base,
    decision: { ...decision, state: ESTADOS_DE_DECISION.reemplazadaPorIbkr, replacedAt: ahora },
    decisionLog,
    reviewNote: null,
  };
}

/**
 * Descarta una operación pendiente (RN-8.3-F). Solo desde «requiere revisión»;
 * si ya no lo está, no cambia nada (DT-6).
 *
 * @param {object} operacion - El documento guardado.
 * @param {{uid: string, ahora: string, id: string}} params - `id` de la decisión nueva.
 * @returns {{cambio: boolean, documento?: object}} `documento`: los campos a actualizar.
 */
function descartar(operacion, { uid, ahora, id }) {
  if (clasificacionDe(operacion).status !== ESTADOS.requiereRevision) return { cambio: false };

  // Una decisión que se veía como «reemplazada por IBKR» deja su sitio a la
  // nueva y pasa a la traza.
  const anterior = operacion.decision || null;
  const decisionLog = anterior ? [...(operacion.decisionLog || []), anterior] : (operacion.decisionLog || []);
  return {
    cambio: true,
    documento: {
      status: ESTADOS.descartada,
      dataHash: operacion.dataHash || huellaDeOperacion(operacion),
      reviewNote: null,
      decision: {
        id,
        action: ACCIONES.descartar,
        state: ESTADOS_DE_DECISION.vigente,
        decidedAt: ahora,
        decidedBy: uid,
        previous: { status: ESTADOS.requiereRevision, reviewNote: operacion.reviewNote || null },
      },
      decisionLog,
    },
  };
}

/**
 * Deshace una decisión vigente: la operación vuelve a su estado anterior, con
 * sus motivos (RN-8.3-G). Con otro `decisionId`, o si la decisión ya no está
 * vigente, no cambia nada (QA-04, DT-6).
 *
 * @param {object} operacion - El documento guardado.
 * @param {{uid: string, ahora: string, decisionId: string}} params
 * @returns {{cambio: boolean, documento?: object}}
 */
function deshacer(operacion, { uid, ahora, decisionId }) {
  const decision = operacion.decision || null;
  if (!esVigente(decision) || decision.id !== decisionId) return { cambio: false };

  const previo = decision.previous || {};
  return {
    cambio: true,
    documento: {
      status: previo.status || ESTADOS.requiereRevision,
      reviewNote: previo.reviewNote || null,
      decision: null,
      decisionLog: [
        ...(operacion.decisionLog || []),
        { ...decision, state: ESTADOS_DE_DECISION.deshecha, undoneAt: ahora, undoneBy: uid },
      ],
    },
  };
}

/**
 * Cuánto cambian las pendientes al pasar de un estado a otro: +1, −1 o 0.
 *
 * @param {string} antes
 * @param {string} despues
 * @returns {number}
 */
function cambioDePendientes(antes, despues) {
  const pendiente = (estado) => (estado === ESTADOS.requiereRevision ? 1 : 0);
  return pendiente(despues) - pendiente(antes);
}

/**
 * Aplica un cambio de pendientes a una cuenta, sin bajar de 0; una cuenta sin
 * pendientes desaparece del mapa (DT-3).
 *
 * @param {Record<string, number>|null|undefined} pendientes
 * @param {string} accountId
 * @param {number} cambio
 * @returns {Record<string, number>}
 */
function ajustarPendientes(pendientes, accountId, cambio) {
  const resultado = { ...(pendientes || {}) };
  const valor = Math.max(0, (resultado[accountId] || 0) + cambio);
  if (valor === 0) delete resultado[accountId];
  else resultado[accountId] = valor;
  return resultado;
}

/**
 * Pendientes por cuenta de IBKR, para el contador del menú y el aviso del
 * panel (RN-8.3-J, DT-3). El navegador suma solo las cuentas asignadas ahora.
 *
 * @param {object[]} operaciones
 * @returns {Record<string, number>}
 */
function pendientesPorCuenta(operaciones) {
  return operaciones.reduce((porCuenta, operacion) => {
    if (clasificacionDe(operacion).status !== ESTADOS.requiereRevision) return porCuenta;
    return { ...porCuenta, [operacion.accountId]: (porCuenta[operacion.accountId] || 0) + 1 };
  }, {});
}

/**
 * La fila que ve el navegador: origen, cuentas, la operación, sus motivos y su
 * decisión (RN-8.3-B). Sin la traza ni quién decidió: es el propio usuario.
 *
 * @param {object} operacion
 * @param {{connectionId: string, tokenLast4: string|null, portfolioAccountId: string|null}} contexto
 * @returns {object}
 */
function filaDeLaBandeja(operacion, { connectionId, tokenLast4, portfolioAccountId }) {
  const { status, reasons } = clasificacionDe(operacion);
  const decision = operacion.decision || null;
  return {
    rowId: `${CANAL_IBKR}:${connectionId}:${operacion.tradeId}`,
    origin: { channel: CANAL_IBKR, connectionId, tokenLast4: tokenLast4 || null },
    accountId: operacion.accountId,
    portfolioAccountId: portfolioAccountId || null,
    trade: {
      tradeId: operacion.tradeId,
      symbol: operacion.symbol ?? null,
      listingExchange: operacion.listingExchange ?? null,
      tradeDate: operacion.tradeDate,
      tradeTime: operacion.tradeTime ?? null,
      side: operacion.side ?? null,
      quantity: operacion.quantity ?? null,
      price: operacion.price ?? null,
      currency: operacion.currency ?? null,
      commission: operacion.commission ?? null,
      commissionCurrency: operacion.commissionCurrency ?? null,
      originalTradeId: operacion.originalTradeId ?? null,
    },
    status,
    reasons,
    reviewNote: operacion.reviewNote || null,
    decision: decision
      ? {
        id: decision.id,
        action: decision.action,
        state: decision.state,
        decidedAt: decision.decidedAt,
        replacedAt: decision.replacedAt || null,
      }
      : null,
  };
}

module.exports = {
  CAMPOS_DE_IBKR,
  ACCIONES,
  ESTADOS_DE_DECISION,
  DECISIONES_RESUELTAS,
  NOTAS,
  CANAL_IBKR,
  huellaDeOperacion,
  fusionarRelectura,
  descartar,
  deshacer,
  cambioDePendientes,
  ajustarPendientes,
  pendientesPorCuenta,
  filaDeLaBandeja,
};
