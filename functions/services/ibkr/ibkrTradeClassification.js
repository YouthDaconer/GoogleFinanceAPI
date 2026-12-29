/**
 * HU 8.2.2 — Si Portastock podrá usar una operación leída de IBKR, y por qué no.
 *
 * Cada operación leída queda en uno de tres estados (RN-8.2-F):
 *
 * | Estado             | Cuándo                                                  |
 * |--------------------|---------------------------------------------------------|
 * | `lista`            | Acción o ETF sin nada que revisar                       |
 * | `requiereRevision` | Anula otra operación, la comisión va en otra divisa o   |
 * |                    | no tiene activo en Portastock (HU 8.4.1)                |
 * | `noCompatible`     | El activo no es una acción ni un ETF (RN-8.2.2-A)       |
 * | `descartada`       | El usuario la descartó en la bandeja (HU 8.3.1)         |
 * | `anulada`          | El usuario aplicó una anulación en la bandeja (HU 8.3.3)|
 *
 * - «No compatible» prevalece: una opción anulada es «no compatible», con el
 *   tipo de activo como único motivo (RN-8.2.2-A).
 * - Los motivos se guardan como códigos con sus datos, no como texto: la vista
 *   los traduce y la bandeja (8.3) los lee.
 * - Es una función pura. La usan el worker al guardar (RN-8.2.2-B) y la
 *   callable para las operaciones leídas antes de esta HU (DT-1).
 * - HU 8.4.1: «lista» exige activo en Portastock (RN-8.4.1-A). El activo lo
 *   resuelve el tramo antes de clasificar (`ibkrAssetResolver`) y viaja en
 *   `asset`: `null` si no se resolvió (motivo `activoSinEquivalencia`); ausente
 *   si la operación se leyó antes de esta HU, que conserva su estado hasta
 *   releer (DT-1).
 *
 * @module services/ibkr/ibkrTradeClassification
 * @see platform-docs/stories/8.2.2-operaciones-no-utilizables-ibkr/refinamiento.md (T1)
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/refinamiento.md (T1)
 * @see platform-docs/stories/8.3.3-aplicar-anulacion-ibkr/refinamiento.md (T1)
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/refinamiento.md (T4)
 */

/**
 * Estados de una operación leída (RN-8.2-F). HU 8.3.1 suma `descartada`: no
 * sale de la clasificación sino de una decisión en la bandeja (RN-8.3-F, DT-2).
 * HU 8.3.3 suma `anulada`, del mismo modo: la original y la anulación quedan
 * así al aplicar la anulación (RN-8.3-E).
 */
const ESTADOS = Object.freeze({
  lista: 'lista',
  requiereRevision: 'requiereRevision',
  noCompatible: 'noCompatible',
  descartada: 'descartada',
  anulada: 'anulada',
});

/** Códigos de los motivos. */
const MOTIVOS = Object.freeze({
  tipoDeActivo: 'tipoDeActivo',
  anula: 'anula',
  comisionEnOtraDivisa: 'comisionEnOtraDivisa',
  /** HU 8.4.1: ninguna equivalencia lleva la operación a un activo de Portastock. */
  activoSinEquivalencia: 'activoSinEquivalencia',
});

/** `Asset Class` de IBKR que Portastock puede usar: acciones, ETF incluidos (RN-8.2.2-A). */
const CLASE_COMPATIBLE = 'STK';

/**
 * @param {unknown} valor
 * @returns {string}
 */
function textoLimpio(valor) {
  return typeof valor === 'string' ? valor.trim() : '';
}

/**
 * ¿Es una acción o un ETF (RN-8.2.2-A)? Solo a esas se les resuelve el activo
 * (HU 8.4.1).
 *
 * @param {{assetClass?: string|null}} operacion
 * @returns {boolean}
 */
function esCompatible(operacion) {
  return textoLimpio(operacion.assetClass).toUpperCase() === CLASE_COMPATIBLE;
}

/**
 * HU 8.4.1 — El motivo «activo sin equivalencia: {símbolo} ({bolsa})».
 *
 * @param {{symbol?: string|null, listingExchange?: string|null}} operacion
 * @returns {{code: string, symbol: string|null, listingExchange: string|null}}
 */
function motivoDeActivo(operacion) {
  return {
    code: MOTIVOS.activoSinEquivalencia,
    symbol: textoLimpio(operacion.symbol) || null,
    listingExchange: textoLimpio(operacion.listingExchange) || null,
  };
}

/**
 * ¿La comisión va en otra divisa que la operación? Solo si hay comisión: una
 * comisión 0 no tiene nada que convertir, venga o no con divisa (RN-8.2.2-A,
 * DT-4).
 *
 * @param {{commission?: number|null, commissionCurrency?: string|null, currency?: string|null}} operacion
 * @returns {boolean}
 */
function comisionEnOtraDivisa(operacion) {
  const comision = operacion.commission;
  if (typeof comision !== 'number' || !Number.isFinite(comision) || comision === 0) return false;
  const divisaComision = textoLimpio(operacion.commissionCurrency).toUpperCase();
  if (!divisaComision) return false;
  return divisaComision !== textoLimpio(operacion.currency).toUpperCase();
}

/**
 * El estado de una operación leída y sus motivos.
 *
 * @param {{assetClass?: string|null, originalTradeId?: string|null, commission?: number|null,
 *   commissionCurrency?: string|null, currency?: string|null}} operacion - En el formato único.
 * @returns {{status: string, reasons: object[]}}
 */
function clasificarOperacion(operacion) {
  const claseDeActivo = textoLimpio(operacion.assetClass).toUpperCase();
  if (!esCompatible(operacion)) {
    // DT-5: un tipo vacío se guarda como `null` y la vista lo muestra «desconocido».
    return {
      status: ESTADOS.noCompatible,
      reasons: [{ code: MOTIVOS.tipoDeActivo, assetClass: claseDeActivo || null }],
    };
  }

  const reasons = [];
  if (operacion.originalTradeId) {
    reasons.push({ code: MOTIVOS.anula, tradeId: String(operacion.originalTradeId) });
  }
  if (comisionEnOtraDivisa(operacion)) {
    reasons.push({
      code: MOTIVOS.comisionEnOtraDivisa,
      currency: textoLimpio(operacion.commissionCurrency).toUpperCase(),
    });
  }
  // HU 8.4.1: `undefined` (leída antes de la HU) no suma el motivo (DT-1).
  if (operacion.asset === null) reasons.push(motivoDeActivo(operacion));
  return { status: reasons.length > 0 ? ESTADOS.requiereRevision : ESTADOS.lista, reasons };
}

/**
 * La clasificación guardada con la operación o, si se leyó antes de esta HU y
 * no la tiene, la calculada ahora (DT-1).
 *
 * @param {object} operacion
 * @returns {{status: string, reasons: object[]}}
 */
function clasificacionDe(operacion) {
  if (Object.values(ESTADOS).includes(operacion.status) && Array.isArray(operacion.reasons)) {
    return { status: operacion.status, reasons: operacion.reasons };
  }
  return clasificarOperacion(operacion);
}

/**
 * HU 8.4.1 — Reajusta solo el motivo del activo de un estado ya decidido o
 * guardado, con el `asset` actual de la operación (DT-3, RN-8.4-G):
 *
 * - lista ↔ requiere revisión según queden motivos;
 * - una descartada sigue descartada, con sus motivos al día (Escenario 11): al
 *   deshacerla vuelve con lo que falte de verdad;
 * - anulada y no compatible no cambian.
 *
 * Sin `asset` (leída antes de la HU) o no compatible, no cambia nada.
 *
 * @param {{status: string, reasons: object[]}} clasificacion
 * @param {{assetClass?: string|null, asset?: object|null, symbol?: string|null,
 *   listingExchange?: string|null}} operacion
 * @returns {{status: string, reasons: object[]}}
 */
function conMotivoDeActivo(clasificacion, operacion) {
  const { status, reasons } = clasificacion;
  if (operacion.asset === undefined || !esCompatible(operacion)) return { status, reasons };
  if (status === ESTADOS.anulada || status === ESTADOS.noCompatible) return { status, reasons };

  const otros = (reasons || []).filter((motivo) => motivo.code !== MOTIVOS.activoSinEquivalencia);
  const motivos = operacion.asset === null ? [...otros, motivoDeActivo(operacion)] : otros;
  if (status === ESTADOS.descartada) return { status, reasons: motivos };
  return { status: motivos.length > 0 ? ESTADOS.requiereRevision : ESTADOS.lista, reasons: motivos };
}

module.exports = {
  ESTADOS,
  MOTIVOS,
  esCompatible,
  clasificarOperacion,
  clasificacionDe,
  conMotivoDeActivo,
};
