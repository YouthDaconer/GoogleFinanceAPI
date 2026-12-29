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
 * HU 8.3.2 — Indicar la comisión en la divisa de la operación:
 * - La comisión indicada va en su propio campo (`indicatedCommission`); la de
 *   IBKR no se toca y la huella sigue siendo la de IBKR (DT-1).
 * - `reasons` guarda lo que falta por resolver: indicar quita el motivo de
 *   comisión (DT-2). Sin otro motivo la operación queda `lista` con una
 *   decisión que se puede deshacer; con otro, sigue pendiente sin decisión
 *   visible y se puede Cambiar (RN-8.3.2-A, DT-3, DT-6).
 * - Cualquier cambio de IBKR quita la comisión indicada (RN-8.3-I, DT-4).
 *
 * HU 8.3.3 — Aplicar una anulación sobre su operación original:
 * - Es la primera acción que toca **dos** operaciones: cada una guarda una
 *   decisión con el mismo `id` y en `annulment` su papel y el `Trade ID` de la
 *   otra (DT-1). Las dos quedan `anulada`, sin motivos ni comisión indicada
 *   (RN-8.3-E, RN-8.3.3-A); lo anterior, incluida la decisión que tuviera la
 *   original, va en `previous` (Escenario 7).
 * - La original que estaba `lista` lleva la decisión oculta (`hidden`): no se ve
 *   en Resueltas, pero sirve para deshacer y releer (DT-2).
 * - Deshacer devuelve cada operación a su `previous`, decisión incluida
 *   (RN-8.3.3-B). Si IBKR cambia cualquiera de las dos, la anulación se deshace
 *   en las dos: la que cambió toma el estado de sus datos nuevos y la otra
 *   vuelve a como estaba (DT-3).
 *
 * HU 8.4.1 — El activo de Portastock no es un dato de IBKR (DT-3):
 * - no entra en la huella y se recalcula en cada lectura (RN-8.4-G): sin nada
 *   decidido, la operación toma la resolución nueva (sale de Pendientes sola o
 *   vuelve a ella, sin decisión en Resueltas, Escenarios 9 y 10);
 * - con algo decidido y los mismos datos, solo se reajusta el motivo
 *   `activoSinEquivalencia` (`conMotivoDeActivo`): una descartada sigue
 *   descartada (Escenario 11); una lista con decisión vigente (comisión
 *   indicada) que pierde el activo vuelve a Pendientes con la comisión indicada
 *   y la decisión pasa a la traza (`deshechaSinActivo`);
 * - deshacer reajusta igual el motivo con el activo de ahora (QA-08).
 *
 * Son funciones puras: las usan el *worker* al guardar y las acciones de la
 * callable. Ninguna toca transacciones, activos ni saldos (RN-8.3-H).
 *
 * @module services/ibkr/ibkrInboxRules
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/refinamiento.md (T1)
 * @see platform-docs/stories/8.3.2-indicar-comision-divisa/refinamiento.md (T1)
 * @see platform-docs/stories/8.3.3-aplicar-anulacion-ibkr/refinamiento.md (T2)
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/refinamiento.md (T5)
 */

const crypto = require('crypto');
const {
  ESTADOS, MOTIVOS, clasificacionDe, conMotivoDeActivo,
} = require('./ibkrTradeClassification');

/** Los datos que trae IBKR de una operación, en el formato único (DT-8). */
const CAMPOS_DE_IBKR = Object.freeze([
  'tradeId', 'orderId', 'executionId', 'accountId', 'symbol', 'conid', 'isin', 'listingExchange',
  'assetClass', 'tradeDate', 'tradeTime', 'side', 'quantity', 'price', 'currency', 'commission',
  'commissionCurrency', 'originalTradeId',
]);

/** Acciones de la bandeja. */
const ACCIONES = Object.freeze({
  descartar: 'descartar',
  indicarComision: 'indicarComision',
  aplicarAnulacion: 'aplicarAnulacion',
});

/** HU 8.3.3: el papel de cada operación en una anulación aplicada (DT-1). */
const ROLES_DE_ANULACION = Object.freeze({ anulacion: 'anulacion', original: 'original' });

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
  /** HU 8.3.2: la comisión indicada que reemplazó Cambiar: solo traza (DT-6). */
  cambiada: 'cambiada',
  /** HU 8.4.1: la operación perdió su activo y volvió a Pendientes: solo traza (DT-3). */
  deshechaSinActivo: 'deshechaSinActivo',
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
 * HU 8.3.3: ¿es una anulación aplicada que sigue rigiendo?
 *
 * @param {object|null|undefined} decision
 * @returns {boolean}
 */
function esAnulacionVigente(decision) {
  return esVigente(decision) && decision.action === ACCIONES.aplicarAnulacion;
}

/**
 * HU 8.3.3: el `Trade ID` de la operación que anula una operación, según su
 * motivo `anula`, o `null` si no tiene ese motivo (ya no está pendiente o no
 * anula nada).
 *
 * @param {object} operacion
 * @returns {string|null}
 */
function originalQueAnula(operacion) {
  const motivo = clasificacionDe(operacion).reasons.find((razon) => razon.code === MOTIVOS.anula);
  return motivo ? String(motivo.tradeId) : null;
}

/**
 * Lo que se guarda al releer una operación (RN-8.3-I).
 *
 * - Con los mismos datos y algo decidido (decisión vigente o comisión
 *   indicada): no cambia nada de lo decidido, ni el estado, ni los motivos que
 *   faltan, ni la comisión indicada (HU 8.3.2, QA-04 c).
 * - Sin decisión vigente: la operación tal como llega, conservando la decisión
 *   visible y la traza. La nota «IBKR cambió» sigue mientras siga pendiente, y
 *   la lleva también una fila con la comisión indicada que IBKR cambió (DT-4).
 * - Con decisión vigente y datos distintos:
 *   - si sigue requiriendo revisión, la decisión se deshace y vuelve a
 *     Pendientes con «IBKR cambió esta operación»;
 *   - si no, toma el estado nuevo (`lista`, o `noCompatible` si cambió el tipo
 *     de activo, DT-7) y la decisión queda «reemplazada por IBKR».
 *
 * Con datos distintos la comisión indicada se quita siempre: era para la
 * operación anterior (HU 8.3.2, DT-4).
 *
 * HU 8.3.3: con una anulación aplicada y datos distintos, la anulación se
 * deshace (`deshacerAnulacionPorIbkr`, DT-3); la otra operación de la pareja la
 * deshace `guardarOperaciones` al terminar (`anulacionDeshechaPorIbkr`).
 *
 * @param {object|null} existente - El documento guardado, o `null` si es nueva.
 * @param {object} nueva - La operación leída, ya clasificada (`status`, `reasons`).
 * @param {string} ahora - ISO de la lectura.
 * @returns {object} Los campos de la bandeja a guardar junto con `nueva`.
 */
function fusionarRelectura(existente, nueva, ahora) {
  const dataHash = huellaDeOperacion(nueva);
  const base = { ...nueva, dataHash, indicatedCommission: null };
  if (!existente) return { ...base, decision: null, decisionLog: [], reviewNote: null };

  const decision = existente.decision || null;
  const decisionLog = existente.decisionLog || [];
  const indicada = existente.indicatedCommission || null;
  // DT-8: las operaciones leídas antes de esta HU no tienen huella guardada.
  const mismosDatos = (existente.dataHash || huellaDeOperacion(existente)) === dataHash;

  if (!mismosDatos && esAnulacionVigente(decision)) return deshacerAnulacionPorIbkr(existente, ahora, nueva);

  if (mismosDatos && (esVigente(decision) || indicada)) {
    // HU 8.4.1 (DT-3): lo decidido se respeta; solo se reajusta el motivo del activo.
    const { status, reasons } = conMotivoDeActivo(clasificacionDe(existente), nueva);
    const pierdeLaDecision = esVigente(decision) && status === ESTADOS.requiereRevision;
    return {
      ...base,
      status,
      reasons,
      indicatedCommission: indicada,
      decision: pierdeLaDecision ? null : decision,
      decisionLog: pierdeLaDecision
        ? [...decisionLog, { ...decision, state: ESTADOS_DE_DECISION.deshechaSinActivo, endedAt: ahora }]
        : decisionLog,
      reviewNote: existente.reviewNote || null,
    };
  }

  if (!esVigente(decision)) {
    const pendiente = nueva.status === ESTADOS.requiereRevision;
    const reviewNote = !pendiente ? null : (indicada ? NOTAS.ibkrCambio : (existente.reviewNote || null));
    return { ...base, decision, decisionLog, reviewNote };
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
 * Indica la comisión en la divisa de la operación (RN-8.3-D, RN-8.3.2-A).
 * Solo en una operación pendiente con el motivo de comisión, o que ya tiene la
 * comisión indicada (Cambiar, DT-6); si no, no cambia nada (DT-6 de la 8.3.1).
 *
 * - Sin otro motivo: queda `lista`, sin motivos, con una decisión vigente que
 *   guarda lo anterior para poder deshacerla (Escenario 1).
 * - Con otro motivo: sigue pendiente con los demás motivos y sin decisión
 *   visible (Escenario 5, DT-3).
 *
 * La comisión de IBKR no se toca (DT-1) y el monto se guarda sin redondear
 * (§4.13). El monto ya viene validado (finito y ≥ 0).
 *
 * @param {object} operacion - El documento guardado.
 * @param {{amount: number, uid: string, ahora: string, id: string}} params - `id` de la decisión nueva.
 * @returns {{cambio: boolean, documento?: object}} `documento`: los campos a actualizar.
 */
function indicarComision(operacion, { amount, uid, ahora, id }) {
  const { status, reasons } = clasificacionDe(operacion);
  if (status !== ESTADOS.requiereRevision) return { cambio: false };
  const anterior = operacion.indicatedCommission || null;
  const conMotivo = reasons.some((motivo) => motivo.code === MOTIVOS.comisionEnOtraDivisa);
  if (!conMotivo && !anterior) return { cambio: false };

  const indicatedCommission = { amount, currency: operacion.currency ?? null, indicatedAt: ahora, indicatedBy: uid };
  const faltan = reasons.filter((motivo) => motivo.code !== MOTIVOS.comisionEnOtraDivisa);
  const decisionLog = [...(operacion.decisionLog || [])];
  if (anterior) {
    decisionLog.push({
      action: ACCIONES.indicarComision,
      state: ESTADOS_DE_DECISION.cambiada,
      indicatedCommission: anterior,
      changedAt: ahora,
      changedBy: uid,
    });
  }
  const dataHash = operacion.dataHash || huellaDeOperacion(operacion);

  if (faltan.length > 0) {
    return {
      cambio: true,
      documento: { status: ESTADOS.requiereRevision, reasons: faltan, indicatedCommission, dataHash, decisionLog },
    };
  }

  // Una decisión que se veía como «reemplazada por IBKR» deja su sitio.
  if (operacion.decision) decisionLog.push(operacion.decision);
  return {
    cambio: true,
    documento: {
      status: ESTADOS.lista,
      reasons: [],
      indicatedCommission,
      dataHash,
      reviewNote: null,
      decision: {
        id,
        action: ACCIONES.indicarComision,
        state: ESTADOS_DE_DECISION.vigente,
        decidedAt: ahora,
        decidedBy: uid,
        previous: {
          status: ESTADOS.requiereRevision,
          reviewNote: operacion.reviewNote || null,
          reasons,
          indicatedCommission: anterior,
        },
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
 * HU 8.3.2: si la decisión guardó los motivos y la comisión indicada, los
 * devuelve; así la de comisión vuelve a Pendientes con su motivo y sin la
 * comisión indicada (Escenario 3). Descartar no los guarda porque no los toca:
 * deshacerlo devuelve la fila con la comisión indicada (Escenario 5, DT-3).
 *
 * HU 8.3.3: deshacer una anulación aplicada se hace en cada operación de la
 * pareja (las dos tienen la decisión con el mismo `id`, DT-1); la original
 * recupera la decisión que tenía antes (Escenario 7, RN-8.3.3-B).
 *
 * @param {object} operacion - El documento guardado.
 * @param {{uid: string, ahora: string, decisionId: string}} params
 * @returns {{cambio: boolean, documento?: object}}
 */
function deshacer(operacion, { uid, ahora, decisionId }) {
  const decision = operacion.decision || null;
  if (!esVigente(decision) || decision.id !== decisionId) return { cambio: false };

  return {
    cambio: true,
    documento: estadoAnterior(operacion, { state: ESTADOS_DE_DECISION.deshecha, undoneAt: ahora, undoneBy: uid }),
  };
}

/**
 * Los campos de una operación tal como estaba antes de su decisión vigente:
 * estado, nota, motivos, comisión indicada y, si la guardó (HU 8.3.3), la
 * decisión anterior. La decisión que termina pasa a la traza con `traza`.
 *
 * @param {object} operacion - Con una decisión vigente.
 * @param {object} traza - Cómo terminó: `state` y cuándo (y quién).
 * @returns {object}
 */
function estadoAnterior(operacion, traza) {
  const decision = operacion.decision;
  const previo = decision.previous || {};
  const documento = {
    status: previo.status || ESTADOS.requiereRevision,
    reviewNote: previo.reviewNote || null,
    decision: previo.decision || null,
    decisionLog: [...(operacion.decisionLog || []), { ...decision, ...traza }],
  };
  if (Array.isArray(previo.reasons)) documento.reasons = previo.reasons;
  if (previo.indicatedCommission !== undefined) documento.indicatedCommission = previo.indicatedCommission;
  return conActivoDeAhora(documento, operacion);
}

/**
 * HU 8.4.1 (QA-08) — Lo que vuelve al deshacer, con el motivo del activo
 * reajustado al `asset` de ahora: una descartada cuyo activo ya se aprendió
 * vuelve «lista». Sin `asset` (leída antes de la HU) no cambia nada.
 *
 * @param {object} documento - Los campos que devuelve `estadoAnterior`.
 * @param {object} operacion - El documento guardado.
 * @returns {object}
 */
function conActivoDeAhora(documento, operacion) {
  if (operacion.asset === undefined) return documento;
  const reasons = Array.isArray(documento.reasons) ? documento.reasons : (operacion.reasons || []);
  const ajustado = conMotivoDeActivo({ status: documento.status, reasons }, operacion);
  return {
    ...documento,
    status: ajustado.status,
    reasons: ajustado.reasons,
    reviewNote: ajustado.status === ESTADOS.requiereRevision ? documento.reviewNote : null,
  };
}

/**
 * Los campos de una operación al quedar anulada (RN-8.3-E, RN-8.3.3-A): sin
 * motivos ni comisión indicada, con la decisión de la pareja y lo anterior en
 * `previous`. Una decisión vigente (descartada, comisión indicada) se guarda
 * ahí para devolverla al deshacer (Escenario 7); una «reemplazada por IBKR»
 * pasa a la traza, como al descartar.
 *
 * @param {object} operacion
 * @param {{decision: object, role: string, pairTradeId: string}} params
 * @returns {object}
 */
function anular(operacion, { decision, role, pairTradeId }) {
  const { status, reasons } = clasificacionDe(operacion);
  const anterior = operacion.decision || null;
  const vigente = esVigente(anterior) ? anterior : null;
  const decisionLog = anterior && !vigente
    ? [...(operacion.decisionLog || []), anterior]
    : (operacion.decisionLog || []);
  // DT-2: la original que estaba lista no tiene nada que mostrar en Resueltas.
  const oculta = role === ROLES_DE_ANULACION.original && status !== ESTADOS.requiereRevision && !vigente;
  return {
    status: ESTADOS.anulada,
    reasons: [],
    indicatedCommission: null,
    dataHash: operacion.dataHash || huellaDeOperacion(operacion),
    reviewNote: null,
    decision: {
      ...decision,
      annulment: { role, pairTradeId },
      ...(oculta ? { hidden: true } : {}),
      previous: {
        status,
        reviewNote: operacion.reviewNote || null,
        reasons,
        indicatedCommission: operacion.indicatedCommission || null,
        decision: vigente,
      },
    },
    decisionLog,
  };
}

/**
 * HU 8.3.3 — Aplica una anulación sobre su operación original (RN-8.3-E).
 *
 * Solo si la anulación está pendiente con el motivo `anula` de esa original y
 * la original no está ya anulada; si no, no cambia nada (DT-6 de la 8.3.1). Que
 * la original exista y esté en una cuenta asignada lo comprueba la acción
 * (DT-4, DT-5).
 *
 * @param {object} anulacion - El documento guardado de la anulación.
 * @param {object|null} original - El de la original, o `null` si no está.
 * @param {{uid: string, ahora: string, id: string}} params - `id` de la decisión nueva.
 * @returns {{cambio: boolean, documento?: object, documentoPareja?: object}}
 *   `documento`: la anulación; `documentoPareja`: la original.
 */
function aplicarAnulacion(anulacion, original, { uid, ahora, id }) {
  if (!original || clasificacionDe(anulacion).status !== ESTADOS.requiereRevision) return { cambio: false };
  if (originalQueAnula(anulacion) !== String(original.tradeId)) return { cambio: false };
  if (clasificacionDe(original).status === ESTADOS.anulada) return { cambio: false };

  const decision = {
    id,
    action: ACCIONES.aplicarAnulacion,
    state: ESTADOS_DE_DECISION.vigente,
    decidedAt: ahora,
    decidedBy: uid,
  };
  return {
    cambio: true,
    documento: anular(anulacion, {
      decision, role: ROLES_DE_ANULACION.anulacion, pairTradeId: String(original.tradeId),
    }),
    documentoPareja: anular(original, {
      decision, role: ROLES_DE_ANULACION.original, pairTradeId: String(anulacion.tradeId),
    }),
  };
}

/**
 * HU 8.3.3 — Deshace por un cambio de IBKR la anulación aplicada de una
 * operación (RN-8.3.3-B, DT-3).
 *
 * - Con `nueva` (esta operación cambió): toma el estado de sus datos nuevos,
 *   aplicando RN-8.3-I a la decisión que tenía antes de la anulación.
 * - Sin `nueva` (cambió la otra de la pareja): vuelve a como estaba.
 *
 * La anulación que queda pendiente lleva «IBKR cambió esta operación», también
 * si la que cambió fue la original (QA-05 b).
 *
 * @param {object} operacion - El documento guardado, con la anulación vigente.
 * @param {string} ahora - ISO de la lectura.
 * @param {object|null} [nueva] - La operación leída, ya clasificada.
 * @returns {object} El documento a guardar.
 */
function deshacerAnulacionPorIbkr(operacion, ahora, nueva = null) {
  const { annulment } = operacion.decision;
  const antes = {
    ...operacion,
    ...estadoAnterior(operacion, { state: ESTADOS_DE_DECISION.deshechaPorIbkr, endedAt: ahora }),
  };
  const documento = nueva ? fusionarRelectura(antes, nueva, ahora) : antes;
  const esLaAnulacion = Boolean(annulment) && annulment.role === ROLES_DE_ANULACION.anulacion;
  if (esLaAnulacion && documento.status === ESTADOS.requiereRevision) {
    return { ...documento, reviewNote: NOTAS.ibkrCambio };
  }
  return documento;
}

/**
 * HU 8.3.3 — Si una relectura deshizo la anulación aplicada de una operación,
 * la otra de la pareja que hay que deshacer también (DT-3).
 *
 * @param {object|null} existente - El documento antes de releer.
 * @param {object} guardada - El documento releído.
 * @returns {{tradeId: string, decisionId: string}|null}
 */
function anulacionDeshechaPorIbkr(existente, guardada) {
  const decision = existente ? existente.decision : null;
  if (!esAnulacionVigente(decision) || !decision.annulment) return null;
  const sigue = esVigente(guardada.decision) && guardada.decision.id === decision.id;
  return sigue ? null : { tradeId: decision.annulment.pairTradeId, decisionId: decision.id };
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
 * La operación resumida que ve el navegador.
 *
 * @param {object} operacion
 * @returns {object}
 */
function resumenDeOperacion(operacion) {
  return {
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
  };
}

/**
 * La fila que ve el navegador: origen, cuentas, la operación, sus motivos, la
 * comisión indicada (HU 8.3.2) y su decisión (RN-8.3-B). Sin la traza ni quién
 * decidió: es el propio usuario.
 *
 * HU 8.3.3: `original` es la operación que anula una fila pendiente con el
 * motivo `anula`, si está entre lo leído y en una cuenta asignada (`null` si
 * no, Escenario 2); y `decision.annulment` dice con quién se anuló.
 *
 * @param {object} operacion
 * @param {{connectionId: string, tokenLast4: string|null, portfolioAccountId: string|null,
 *   original?: object|null}} contexto
 * @returns {object}
 */
function filaDeLaBandeja(operacion, {
  connectionId, tokenLast4, portfolioAccountId, original = null,
}) {
  const { status, reasons } = clasificacionDe(operacion);
  const decision = operacion.decision || null;
  return {
    rowId: `${CANAL_IBKR}:${connectionId}:${operacion.tradeId}`,
    origin: { channel: CANAL_IBKR, connectionId, tokenLast4: tokenLast4 || null },
    accountId: operacion.accountId,
    portfolioAccountId: portfolioAccountId || null,
    trade: resumenDeOperacion(operacion),
    original: original ? resumenDeOperacion(original) : null,
    status,
    reasons,
    reviewNote: operacion.reviewNote || null,
    // HU 8.3.2: lo que indicó el usuario; quién y cuándo no hacen falta.
    indicatedCommission: operacion.indicatedCommission
      ? { amount: operacion.indicatedCommission.amount, currency: operacion.indicatedCommission.currency }
      : null,
    decision: decision
      ? {
        id: decision.id,
        action: decision.action,
        state: decision.state,
        decidedAt: decision.decidedAt,
        replacedAt: decision.replacedAt || null,
        annulment: decision.annulment
          ? { role: decision.annulment.role, pairTradeId: decision.annulment.pairTradeId }
          : null,
      }
      : null,
  };
}

module.exports = {
  CAMPOS_DE_IBKR,
  ACCIONES,
  ROLES_DE_ANULACION,
  ESTADOS_DE_DECISION,
  DECISIONES_RESUELTAS,
  NOTAS,
  CANAL_IBKR,
  huellaDeOperacion,
  esAnulacionVigente,
  originalQueAnula,
  fusionarRelectura,
  descartar,
  indicarComision,
  aplicarAnulacion,
  deshacer,
  deshacerAnulacionPorIbkr,
  anulacionDeshechaPorIbkr,
  cambioDePendientes,
  ajustarPendientes,
  pendientesPorCuenta,
  filaDeLaBandeja,
};
