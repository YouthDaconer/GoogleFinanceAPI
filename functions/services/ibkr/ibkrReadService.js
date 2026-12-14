/**
 * HU 8.2.1 — Una lectura de operaciones de IBKR, de principio a fin.
 *
 * La corre el worker (`ibkrReadWorker`) cuando `startRead` deja una lectura
 * en cola. No depende del navegador: si el usuario cierra la página, termina
 * igual (Escenario 7, DT-1).
 *
 * Pasos:
 * 1. Toma la lectura (`enCola` → `leyendo`) si sigue siendo la vigente.
 * 2. Vuelve a comprobar que la conexión existe y es utilizable (RN-8.2-J).
 * 3. Descifra el *token* y pide el informe con el cliente de la HU 8.1: una
 *    sola consulta, el presupuesto por *token* y sin reintentos tras 1018 o
 *    1025 (RN-8.2.1-B, RN-8.2.1-C).
 * 4. Lee **todo** el informe antes de escribir nada: si algo no sirve, no se
 *    guarda nada (RN-8.2.1-C, RN-8.2-D, DT-2, DT-3).
 * 5. Guarda las operaciones de las cuentas asignadas desde la fecha elegida
 *    (RN-8.2-A, RN-8.2-G), y cierra la lectura con su resumen y las cuentas
 *    nuevas de la consulta (RN-8.2.1-D, RN-8.2.1-E).
 *    HU 8.2.2: cada operación se guarda con su estado y sus motivos, que se
 *    recalculan en cada lectura (RN-8.2.2-B).
 *
 * Ningún paso toca transacciones, activos ni saldos.
 *
 * El *token* descifrado solo vive en memoria durante el paso 3: no se guarda,
 * no se registra y no viaja en ningún error (RN-8.2-L).
 *
 * @module services/ibkr/ibkrReadService
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T6)
 * @see platform-docs/stories/8.2.2-operaciones-no-utilizables-ibkr/refinamiento.md (T2)
 */

const { DateTime } = require('luxon');
const admin = require('../firebaseAdmin');
const config = require('./ibkrConfig');
const flex = require('./ibkrFlexClient');
const { leerOperaciones } = require('./ibkrFlexReport');
const presupuesto = require('./ibkrRequestBudget');
const boveda = require('./ibkrTokenVault');
const reglas = require('./ibkrConnectionRules');
const conexionesRepo = require('./ibkrConnectionsRepository');
const lecturasRepo = require('./ibkrReadsRepository');
const { ocultarToken } = require('./ibkrRedaction');
const { clasificarOperacion } = require('./ibkrTradeClassification');

const { CAUSAS_DE_LECTURA } = config;

/** Causas de IBKR que dejan la conexión en «requiere renovar» (1012, 1015). */
const CAUSAS_TOKEN_RECHAZADO = ['tokenVencido', 'tokenInvalido'];

/**
 * Un fallo que termina la lectura sin guardar nada.
 */
class LecturaFallida extends Error {
  /**
   * @param {string} causa
   * @param {object} [extra] - Datos para el mensaje (código de IBKR, faltantes…).
   */
  constructor(causa, extra = {}) {
    super(causa);
    this.name = 'LecturaFallida';
    this.causa = causa;
    this.extra = extra;
  }
}

/**
 * Ayer en la zona del proyecto: IBKR publica las operaciones al cierre, así
 * que es el último día que una lectura puede traer (RN-8.2.1-A).
 *
 * @param {Date} ahora
 * @returns {string}
 */
function ayerEnZona(ahora) {
  return DateTime.fromJSDate(ahora, { zone: config.ZONA }).minus({ days: 1 }).toISODate();
}

/**
 * Pasa la lectura de `enCola` a `leyendo` si sigue siendo la vigente.
 *
 * @param {string} connectionId
 * @param {string} readId
 * @param {string} ahora - ISO
 * @returns {Promise<boolean>} `false` si otra lectura la reemplazó.
 */
async function tomarLectura(connectionId, readId, ahora) {
  const ref = lecturasRepo.refLectura(connectionId);
  return admin.firestore().runTransaction(async (tx) => {
    const snapshot = await tx.get(ref);
    const lectura = snapshot.exists ? snapshot.data() : null;
    if (!lectura || lectura.readId !== readId || lectura.status !== 'enCola') return false;
    tx.set(ref, { ...lectura, status: 'leyendo', startedAt: ahora });
    return true;
  });
}

/**
 * ¿La lectura sigue siendo la vigente? Si pasaron los 2 minutos del bloqueo y
 * el usuario inició otra, esta no debe escribir encima (RN-8.2.1-B).
 *
 * @param {string} connectionId
 * @param {string} readId
 * @returns {Promise<boolean>}
 */
async function sigueVigente(connectionId, readId) {
  const snapshot = await lecturasRepo.refLectura(connectionId).get();
  return snapshot.exists && snapshot.data().readId === readId;
}

/**
 * Cierra la lectura como fallida. Lo leído antes y la última lectura buena
 * quedan como estaban (QA-06). Con el *token* rechazado, la conexión pasa a
 * «requiere renovar» (RN-8.2.1-C).
 *
 * @param {object} lectura
 * @param {LecturaFallida} fallo
 * @param {string} ahora - ISO
 */
async function cerrarComoFallida(lectura, fallo, ahora) {
  const { userId, connectionId, readId } = lectura;
  const refLectura = lecturasRepo.refLectura(connectionId);
  const refConexiones = conexionesRepo.refConexiones(userId);
  const tokenRechazado = CAUSAS_TOKEN_RECHAZADO.includes(fallo.causa);

  await admin.firestore().runTransaction(async (tx) => {
    const [lecturaSnap, conexionesSnap] = await Promise.all([tx.get(refLectura), tx.get(refConexiones)]);
    const actual = lecturaSnap.exists ? lecturaSnap.data() : null;
    if (!actual || actual.readId !== readId) return;

    tx.set(refLectura, {
      ...actual,
      status: 'fallida',
      finishedAt: ahora,
      error: { causa: fallo.causa, ...fallo.extra },
    });

    const conexiones = conexionesRepo.conexionesDe(conexionesSnap);
    if (tokenRechazado && conexiones[connectionId]) {
      tx.set(refConexiones, {
        userId,
        connections: { ...conexiones, [connectionId]: { ...conexiones[connectionId], tokenRejectedAt: ahora } },
      });
    }
  });
}

/**
 * Cierra la lectura como terminada, con su resumen (RN-8.2.1-D) y las cuentas
 * nuevas de la consulta en la conexión (RN-8.2.1-E).
 *
 * @param {object} lectura
 * @param {{hasta: string, cantidad: number, cuentasDeLaConsulta: string[]}} resultado
 * @param {string} ahora - ISO
 * @returns {Promise<boolean>} `false` si otra lectura la reemplazó.
 */
async function cerrarComoTerminada(lectura, { hasta, cantidad, cuentasDeLaConsulta }, ahora) {
  const { userId, connectionId, readId, from } = lectura;
  const refLectura = lecturasRepo.refLectura(connectionId);
  const refConexiones = conexionesRepo.refConexiones(userId);

  return admin.firestore().runTransaction(async (tx) => {
    const [lecturaSnap, conexionesSnap] = await Promise.all([tx.get(refLectura), tx.get(refConexiones)]);
    const actual = lecturaSnap.exists ? lecturaSnap.data() : null;
    if (!actual || actual.readId !== readId) return false;

    tx.set(refLectura, {
      ...actual,
      status: 'terminada',
      finishedAt: ahora,
      error: null,
      accountsInQuery: cuentasDeLaConsulta,
      lastSuccess: { at: ahora, from, to: hasta, count: cantidad },
    });

    const conexiones = conexionesRepo.conexionesDe(conexionesSnap);
    const conexion = conexiones[connectionId];
    if (conexion) {
      tx.set(refConexiones, {
        userId,
        connections: {
          ...conexiones,
          [connectionId]: { ...conexion, newAccounts: reglas.cuentasNuevas(conexion.accounts, cuentasDeLaConsulta) },
        },
      });
    }
    return true;
  });
}

/**
 * La conexión de la lectura, si sigue existiendo y es utilizable.
 *
 * @param {object} lectura
 * @param {Date} ahora
 * @returns {Promise<{conexion: object, asignadas: Set<string>}>}
 * @throws {LecturaFallida}
 */
async function conexionUtilizable(lectura, ahora) {
  const conexion = (await conexionesRepo.leerConexiones(lectura.userId))[lectura.connectionId];
  if (!conexion) throw new LecturaFallida(CAUSAS_DE_LECTURA.conexionNoUtilizable);

  const cuentasActivas = await conexionesRepo.cuentasDePortafolioActivas(lectura.userId);
  const estado = reglas.estadoDeConexion(conexion, { hoy: reglas.hoyEnZona(ahora), cuentasActivas });
  if (!reglas.esUtilizable(estado)) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.conexionNoUtilizable, { estado });
  }

  const asignadas = new Set((conexion.accounts || [])
    .filter((cuenta) => cuenta.portfolioAccountId && cuentasActivas.has(cuenta.portfolioAccountId))
    .map((cuenta) => cuenta.accountId));
  return { conexion, asignadas };
}

/**
 * Descifra el *token* de la conexión y pide el informe a IBKR.
 *
 * @param {object} lectura
 * @param {object} conexion
 * @returns {Promise<string>} El XML del informe.
 * @throws {LecturaFallida}
 */
async function pedirInforme(lectura, conexion) {
  const secreto = await conexionesRepo.refSecreto(lectura.connectionId).get();
  if (!secreto.exists || secreto.data().userId !== lectura.userId) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.conexionNoUtilizable);
  }

  let token = null;
  try {
    token = await boveda.descifrarToken(secreto.data().tokenCiphertext);
    const tokenHash = presupuesto.hashDeToken(token);
    const respuesta = await flex.obtenerInforme({
      token,
      queryId: conexion.queryId,
      reservar: () => presupuesto.reservarPeticion(tokenHash),
    });
    if (respuesta.formato !== 'xml') throw new LecturaFallida(CAUSAS_DE_LECTURA.formatoNoXml);
    return respuesta.contenido;
  } catch (error) {
    if (error instanceof LecturaFallida) throw error;
    if (error instanceof flex.IbkrFlexError) {
      console.warn(`[ibkrReadService] readId: ${lectura.readId}, IBKR rechazó: ${error.causa} (${error.codigoIbkr ?? '-'})${error.detalle ? ` [${error.detalle}]` : ''}`);
      throw new LecturaFallida(error.causa, { codigoIbkr: error.codigoIbkr ?? null });
    }
    console.error(`[ibkrReadService] readId: ${lectura.readId}, error al pedir el informe: ${error && error.name}: ${ocultarToken(error && error.message, token)}`);
    throw new LecturaFallida(CAUSAS_DE_LECTURA.errorInterno);
  }
}

/**
 * Lo que se guarda del informe, o por qué no se guarda nada.
 *
 * @param {string} xml
 * @param {string} desde - `YYYY-MM-DD` elegido por el usuario.
 * @param {Set<string>} asignadas - Cuentas de IBKR asignadas.
 * @returns {{operaciones: object[], periodo: {desde: string, hasta: string}|null, cuentas: string[], sinIdentificador: number}}
 * @throws {LecturaFallida}
 */
function operacionesAGuardar(xml, desde, asignadas) {
  const leido = leerOperaciones(xml);

  if (leido.faltantes.length > 0) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.consultaIncompleta, { faltantes: leido.faltantes });
  }
  if (leido.agrupadaPorOrden) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.agrupadaPorOrden);
  }
  if (leido.formatoDeFechaInvalido) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.formatoDeFecha);
  }
  // DT-2: si la consulta empieza después de la fecha elegida, lo leído estaría
  // incompleto sin que el usuario lo sepa. Mejor no guardar nada y decirlo.
  if (leido.periodo && leido.periodo.desde > desde) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.periodoInsuficiente, { queryFrom: leido.periodo.desde });
  }

  // RN-8.2.2-B: el estado se calcula con los datos de esta lectura; releer
  // reemplaza el documento, así que nunca queda uno viejo.
  const operaciones = leido.operaciones
    .filter((operacion) => asignadas.has(operacion.accountId) && operacion.tradeDate >= desde)
    .map((operacion) => ({ ...operacion, ...clasificarOperacion(operacion) }));

  return { operaciones, periodo: leido.periodo, cuentas: leido.cuentas, sinIdentificador: leido.sinIdentificador };
}

/**
 * Corre una lectura completa. Nunca lanza: todo fallo queda en la lectura.
 *
 * @param {{userId: string, connectionId: string, readId: string, from: string}} lectura
 * @param {{ahora?: () => Date}} [opciones]
 * @returns {Promise<{desenlace: 'descartada'|'terminada'|'fallida', causa?: string, cantidad?: number}>}
 */
async function ejecutarLectura(lectura, { ahora = () => new Date() } = {}) {
  const { userId, connectionId, readId, from } = lectura;
  const prefijo = `[ibkrReadService] userId: ${userId}, connectionId: ${connectionId}, readId: ${readId}`;

  if (!(await tomarLectura(connectionId, readId, ahora().toISOString()))) {
    console.log(`${prefijo}, descartada: ya no es la lectura vigente`);
    return { desenlace: 'descartada' };
  }

  try {
    const { conexion, asignadas } = await conexionUtilizable(lectura, ahora());
    const xml = await pedirInforme(lectura, conexion);
    const { operaciones, periodo, cuentas, sinIdentificador } = operacionesAGuardar(xml, from, asignadas);

    if (sinIdentificador > 0) {
      console.warn(`${prefijo}, ${sinIdentificador} ejecuciones sin Trade ID no se guardaron`);
    }

    if (!(await sigueVigente(connectionId, readId))) {
      console.log(`${prefijo}, descartada antes de guardar: otra lectura la reemplazó`);
      return { desenlace: 'descartada' };
    }

    const momento = ahora();
    await lecturasRepo.guardarOperaciones(connectionId, operaciones, momento.toISOString());
    const hasta = (periodo && periodo.hasta) || ayerEnZona(momento);
    const cerrada = await cerrarComoTerminada(
      lectura,
      { hasta, cantidad: operaciones.length, cuentasDeLaConsulta: cuentas },
      momento.toISOString(),
    );
    if (!cerrada) return { desenlace: 'descartada' };

    console.log(`${prefijo}, terminada: ${operaciones.length} operaciones del ${from} al ${hasta}`);
    return { desenlace: 'terminada', cantidad: operaciones.length };
  } catch (error) {
    const fallo = error instanceof LecturaFallida ? error : new LecturaFallida(CAUSAS_DE_LECTURA.errorInterno);
    if (!(error instanceof LecturaFallida)) {
      console.error(`${prefijo}, error inesperado: ${error && error.name}: ${error && error.message}`);
    }
    try {
      await cerrarComoFallida(lectura, fallo, ahora().toISOString());
    } catch (cierre) {
      console.error(`${prefijo}, no se pudo cerrar como fallida: ${cierre && cierre.message}`);
    }
    console.log(`${prefijo}, fallida: ${fallo.causa}`);
    return { desenlace: 'fallida', causa: fallo.causa };
  }
}

module.exports = {
  LecturaFallida,
  CAUSAS_TOKEN_RECHAZADO,
  operacionesAGuardar,
  ejecutarLectura,
};
