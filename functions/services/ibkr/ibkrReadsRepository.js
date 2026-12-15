/**
 * HU 8.2.1 — Dónde viven las lecturas de operaciones de IBKR.
 *
 * | Documento                                   | Contenido                                     | Cliente      |
 * |---------------------------------------------|-----------------------------------------------|--------------|
 * | `ibkrReads/{connectionId}`                  | La lectura en curso o la última, y la última  | Lee el dueño |
 * |                                             | que terminó bien                              |              |
 * | `ibkrReads/{connectionId}/trades/{tradeId}` | Una operación leída, en el formato único      | Sin acceso   |
 *
 * - Un documento de lectura por conexión: «una lectura a la vez» (RN-8.2.1-B)
 *   es una transacción sobre él, y el worker escucha su ruta. Las escrituras
 *   en `trades` no lo disparan.
 * - El id de cada operación es su `Trade ID` (RN-8.2-G): releer la reemplaza
 *   con lo que trae IBKR y nunca crea otra. Las que una lectura no trae no se
 *   borran.
 * - La vista se sirve por la callable (DT-4), que filtra por las cuentas
 *   asignadas **ahora** (RN-8.2-A). El filtro se hace en memoria al recorrer
 *   por `sortKey`, para no necesitar un índice compuesto. Los filtros de la
 *   HU 8.2.2 (estado y cuenta) se aplican igual (DT-3).
 * - El resumen por estado cuenta con `count()` sobre `accountId in` y
 *   `status ==`, que Firestore resuelve con los índices simples (DT-2).
 * - HU 8.2.3 (DT-5): `ibkrReads/{connectionId}/private/snapshot` guarda el
 *   *token* cifrado, la consulta y las cuentas con que empezó una lectura de
 *   varios tramos. No tiene `match` en `firestore.rules`, así que el cliente no
 *   la ve; Desconectar la borra con todo lo demás (`recursiveDelete`).
 * - HU 8.3.1: cada operación es una fila de la bandeja (DT-1). Releer conserva
 *   lo decidido o lo deshace si IBKR cambió la operación (`fusionarRelectura`,
 *   RN-8.3-I), así que guardar lee antes lo que ya existe. Las pendientes se
 *   consultan por `status` y las resueltas por `decision.state`, con índices
 *   simples. Desconectar borra filas y decisiones (RN-8.3-L).
 *
 * @module services/ibkr/ibkrReadsRepository
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T5)
 * @see platform-docs/stories/8.2.2-operaciones-no-utilizables-ibkr/refinamiento.md (T3)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T6)
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/refinamiento.md (T2)
 */

const admin = require('../firebaseAdmin');
const { TAMANO_LOTE } = require('./ibkrConfig');
const { ESTADOS } = require('./ibkrTradeClassification');
const bandeja = require('./ibkrInboxRules');

const LECTURAS = 'ibkrReads';
const OPERACIONES = 'trades';

/** Cuántas operaciones se recorren por consulta al armar una página. */
const RECORRIDO_POR_CONSULTA = 200;

/** Tope de valores de un filtro `in` de Firestore. */
const MAXIMO_IN = 30;

/** Tope de filas por pestaña y conexión en la bandeja (HU 8.3.1, DT-4). */
const TOPE_FILAS_BANDEJA = 500;

function db() {
  return admin.firestore();
}

/** @param {string} connectionId */
function refLectura(connectionId) {
  return db().collection(LECTURAS).doc(connectionId);
}

/**
 * La instantánea de la lectura en curso (HU 8.2.3, DT-5).
 *
 * @param {string} connectionId
 */
function refInstantanea(connectionId) {
  return refLectura(connectionId).collection('private').doc('snapshot');
}

/** @param {string} connectionId */
function refOperaciones(connectionId) {
  return refLectura(connectionId).collection(OPERACIONES);
}

/**
 * El id del documento de una operación: su `Trade ID`. Firestore no admite
 * `/` en un id; IBKR no lo usa, pero no se arriesga.
 *
 * @param {string} tradeId
 * @returns {string}
 */
function idDeOperacion(tradeId) {
  return String(tradeId).replace(/\//g, '_');
}

/**
 * Orden de la vista: las más recientes primero (fecha, hora y, a igualdad, el
 * `Trade ID`). Único por operación, así que sirve de cursor.
 *
 * @param {{tradeDate: string, tradeTime: string|null, tradeId: string}} operacion
 * @returns {string}
 */
function claveDeOrden(operacion) {
  return `${operacion.tradeDate} ${operacion.tradeTime || '00:00:00'} ${String(operacion.tradeId).padStart(20, '0')}`;
}

/**
 * Guarda las operaciones de una lectura, en lotes de hasta 500.
 *
 * HU 8.3.1: cada lote lee antes lo que ya existe y lo fusiona con lo leído
 * (`fusionarRelectura`): una decisión de la bandeja sobrevive a la relectura si
 * IBKR no cambió la operación, y se deshace o se reemplaza si la cambió
 * (RN-8.3-I).
 *
 * @param {string} connectionId
 * @param {object[]} operaciones - En el formato único (`leerOperaciones`), ya clasificadas.
 * @param {string} ahora - ISO de la lectura.
 * @returns {Promise<number>} Cuántas se guardaron.
 */
async function guardarOperaciones(connectionId, operaciones, ahora) {
  const coleccion = refOperaciones(connectionId);
  for (let inicio = 0; inicio < operaciones.length; inicio += TAMANO_LOTE) {
    const lote = operaciones.slice(inicio, inicio + TAMANO_LOTE);
    const refs = lote.map((operacion) => coleccion.doc(idDeOperacion(operacion.tradeId)));
    const existentes = await db().getAll(...refs);
    const batch = db().batch();
    lote.forEach((operacion, i) => {
      const existente = existentes[i] && existentes[i].exists ? existentes[i].data() : null;
      batch.set(refs[i], {
        ...bandeja.fusionarRelectura(existente, operacion, ahora),
        sortKey: claveDeOrden(operacion),
        lastReadAt: ahora,
      });
    });
    await batch.commit();
  }
  return operaciones.length;
}

/**
 * Una página de operaciones de las cuentas asignadas, las más recientes primero.
 *
 * @param {string} connectionId
 * @param {string[]} cuentas - Cuentas de IBKR asignadas ahora.
 * @param {{cursor?: string|null, limite: number, filtro?: (operacion: object) => boolean}} opciones
 *   `filtro`: predicado opcional (estado, cuenta elegida — HU 8.2.2, DT-3).
 * @returns {Promise<{operaciones: object[], siguiente: string|null}>}
 *   `siguiente` es el cursor de la próxima página, o `null` si no hay más.
 */
async function paginaDeOperaciones(connectionId, cuentas, { cursor = null, limite, filtro = null }) {
  const asignadas = new Set(cuentas);
  const operaciones = [];
  if (asignadas.size === 0) return { operaciones, siguiente: null };

  let desde = cursor;
  for (;;) {
    let consulta = refOperaciones(connectionId).orderBy('sortKey', 'desc');
    if (desde) consulta = consulta.startAfter(desde);
    const snapshot = await consulta.limit(RECORRIDO_POR_CONSULTA).get();

    for (const doc of snapshot.docs) {
      const operacion = doc.data();
      if (!asignadas.has(operacion.accountId)) continue;
      if (filtro && !filtro(operacion)) continue;
      if (operaciones.length === limite) {
        return { operaciones, siguiente: operaciones[operaciones.length - 1].sortKey };
      }
      operaciones.push(operacion);
    }

    if (snapshot.docs.length < RECORRIDO_POR_CONSULTA) {
      return { operaciones, siguiente: null };
    }
    desde = snapshot.docs[snapshot.docs.length - 1].data().sortKey;
  }
}

/**
 * Cuántas operaciones leídas hay de las cuentas asignadas.
 *
 * @param {string} connectionId
 * @param {string[]} cuentas
 * @returns {Promise<number>}
 */
async function contarOperaciones(connectionId, cuentas) {
  let total = 0;
  for (let inicio = 0; inicio < cuentas.length; inicio += MAXIMO_IN) {
    const snapshot = await refOperaciones(connectionId)
      .where('accountId', 'in', cuentas.slice(inicio, inicio + MAXIMO_IN))
      .count()
      .get();
    total += snapshot.data().count;
  }
  return total;
}

/**
 * Cuántas operaciones leídas hay de las cuentas asignadas con un estado.
 *
 * @param {string} connectionId
 * @param {string[]} cuentas
 * @param {string} estado
 * @returns {Promise<number>}
 */
async function contarConEstado(connectionId, cuentas, estado) {
  let total = 0;
  for (let inicio = 0; inicio < cuentas.length; inicio += MAXIMO_IN) {
    const snapshot = await refOperaciones(connectionId)
      .where('accountId', 'in', cuentas.slice(inicio, inicio + MAXIMO_IN))
      .where('status', '==', estado)
      .count()
      .get();
    total += snapshot.data().count;
  }
  return total;
}

/**
 * El resumen por estado de todo lo leído de las cuentas asignadas, sin los
 * filtros de la vista (RN-8.2.2-C).
 *
 * «Lista» es el total menos las demás: así cuentan como lista las
 * operaciones leídas antes de la HU 8.2.2, que no tienen estado guardado
 * hasta releer (DT-1). HU 8.3.1 (DT-2): las descartadas se cuentan aparte para
 * no inflar «Listas».
 *
 * @param {string} connectionId
 * @param {string[]} cuentas - Cuentas de IBKR asignadas ahora.
 * @returns {Promise<{total: number, lista: number, requiereRevision: number, noCompatible: number, descartada: number}>}
 */
async function resumenDeOperaciones(connectionId, cuentas) {
  if (cuentas.length === 0) return { total: 0, lista: 0, requiereRevision: 0, noCompatible: 0, descartada: 0 };
  const [total, requiereRevision, noCompatible, descartada] = await Promise.all([
    contarOperaciones(connectionId, cuentas),
    contarConEstado(connectionId, cuentas, ESTADOS.requiereRevision),
    contarConEstado(connectionId, cuentas, ESTADOS.noCompatible),
    contarConEstado(connectionId, cuentas, ESTADOS.descartada),
  ]);
  return {
    total,
    lista: total - requiereRevision - noCompatible - descartada,
    requiereRevision,
    noCompatible,
    descartada,
  };
}

/**
 * Pendientes de la bandeja por cuenta de IBKR, de todas las cuentas de la
 * conexión (HU 8.3.1, DT-3). El navegador suma solo las asignadas ahora.
 *
 * @param {string} connectionId
 * @returns {Promise<Record<string, number>>}
 */
async function pendientesPorCuenta(connectionId) {
  const snapshot = await refOperaciones(connectionId)
    .where('status', '==', ESTADOS.requiereRevision)
    .get();
  return bandeja.pendientesPorCuenta(snapshot.docs.map((doc) => doc.data()));
}

/**
 * Las filas de la bandeja de una conexión: las pendientes y las resueltas,
 * las más recientes primero (HU 8.3.1). Sin `orderBy` en la consulta, para no
 * necesitar índices compuestos: se ordena en memoria, con un tope por pestaña
 * (DT-4).
 *
 * @param {string} connectionId
 * @returns {Promise<{pendientes: object[], resueltas: object[], recortada: boolean}>}
 *   `recortada`: alguna pestaña llegó al tope.
 */
async function filasDeLaBandeja(connectionId) {
  const [pendientesSnap, resueltasSnap] = await Promise.all([
    refOperaciones(connectionId)
      .where('status', '==', ESTADOS.requiereRevision)
      .limit(TOPE_FILAS_BANDEJA + 1)
      .get(),
    refOperaciones(connectionId)
      .where('decision.state', 'in', bandeja.DECISIONES_RESUELTAS)
      .limit(TOPE_FILAS_BANDEJA + 1)
      .get(),
  ]);
  const recortada = pendientesSnap.docs.length > TOPE_FILAS_BANDEJA
    || resueltasSnap.docs.length > TOPE_FILAS_BANDEJA;

  const pendientes = pendientesSnap.docs.map((doc) => doc.data())
    .sort((a, b) => String(b.sortKey || '').localeCompare(String(a.sortKey || '')))
    .slice(0, TOPE_FILAS_BANDEJA);
  const fechaDeDecision = (operacion) => operacion.decision.replacedAt || operacion.decision.decidedAt || '';
  const resueltas = resueltasSnap.docs.map((doc) => doc.data())
    .sort((a, b) => String(fechaDeDecision(b)).localeCompare(String(fechaDeDecision(a))))
    .slice(0, TOPE_FILAS_BANDEJA);
  return { pendientes, resueltas, recortada };
}

/**
 * Borra la lectura de una conexión y todas sus operaciones leídas
 * (Escenario 10, RN-8.2-K). Idempotente.
 *
 * @param {string} connectionId
 * @returns {Promise<void>}
 */
async function borrarLecturas(connectionId) {
  await db().recursiveDelete(refLectura(connectionId));
}

module.exports = {
  LECTURAS,
  OPERACIONES,
  refLectura,
  refInstantanea,
  refOperaciones,
  idDeOperacion,
  claveDeOrden,
  guardarOperaciones,
  paginaDeOperaciones,
  contarOperaciones,
  resumenDeOperaciones,
  pendientesPorCuenta,
  filasDeLaBandeja,
  borrarLecturas,
  TOPE_FILAS_BANDEJA,
};
