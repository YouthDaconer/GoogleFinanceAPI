/**
 * HU 8.2.1 / HU 8.2.3 — Un tramo de una lectura de operaciones de IBKR.
 *
 * Una lectura cubre de la fecha «desde» a ayer, en tramos de hasta 365 días
 * (RN-8.2-C). El *worker* (`ibkrReadWorker`) corre **un tramo por invocación**
 * y deja el siguiente en cola, así que la lectura sigue aunque el usuario
 * cierre la página y ninguna invocación se acerca a su tope de tiempo (DT-2).
 * La lectura del último año de la HU 8.2.1 es el caso de un solo tramo.
 *
 * Pasos de un tramo:
 * 1. Lo toma (`enCola` → `leyendo`) si sigue siendo el vigente.
 * 2. Tramo 0: comprueba la conexión (RN-8.2-J) y guarda la instantánea con el
 *    *token* cifrado, la consulta y las cuentas asignadas. Los demás tramos
 *    usan esa instantánea: renovar o editar no cambian la lectura en curso
 *    (RN-8.2.3-C, DT-5).
 * 3. Comprueba el plan en cada tramo: sin él, la lectura se detiene
 *    (RN-8.2.3-C, DT-8).
 * 4. Pide el informe del tramo con su periodo (`fd`/`td`), esperando cupo del
 *    presupuesto por *token* (DT-1, DT-4). Sin reintentos tras 1018 o 1025.
 * 5. Lee **todo** el informe antes de escribir nada (RN-8.2-D) y guarda las
 *    operaciones por `Trade ID`, sin duplicar (RN-8.2-G). Cada operación con su
 *    estado y sus motivos (HU 8.2.2, RN-8.2.2-B).
 *    HU 8.4.1: antes de guardar resuelve el activo de Portastock de cada una
 *    (`ibkrAssetResolver`) y la clasifica con él; después de guardar, si el
 *    tramo sigue vigente, aprende por instrumento lo que resolvió la memoria
 *    por símbolo. Si el servicio de cotizaciones no responde, el tramo no guarda
 *    nada y termina con `cotizacionesNoDisponibles` (DT-4).
 * 6. Avanza al siguiente tramo, o cierra la lectura como completa con su
 *    resumen (RN-8.2-H, DT-9). HU 8.3.1: el avance lleva las pendientes de la
 *    bandeja por cuenta (`pendingByAccount`, DT-3), recontadas tras guardar.
 *
 * Si un tramo falla, la lectura termina `incompleta` (conserva lo leído) o
 * `fallida` («rechazada»), según `desenlaceDelFallo` (RN-8.2.3-A, DT-6).
 *
 * Ningún paso toca transacciones, activos ni saldos. El *token* descifrado
 * solo vive en memoria durante el paso 4: no se guarda, no se registra y no
 * viaja en ningún error (RN-8.2-L).
 *
 * @module services/ibkr/ibkrReadService
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T6)
 * @see platform-docs/stories/8.2.2-operaciones-no-utilizables-ibkr/refinamiento.md (T2)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T6)
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/refinamiento.md (T3)
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/refinamiento.md (T6)
 */

const admin = require('../firebaseAdmin');
const config = require('./ibkrConfig');
const flex = require('./ibkrFlexClient');
const { leerOperaciones } = require('./ibkrFlexReport');
const presupuesto = require('./ibkrRequestBudget');
const boveda = require('./ibkrTokenVault');
const reglas = require('./ibkrConnectionRules');
const acceso = require('./ibkrAccess');
const conexionesRepo = require('./ibkrConnectionsRepository');
const lecturasRepo = require('./ibkrReadsRepository');
const { ocultarToken } = require('./ibkrRedaction');
const { clasificarOperacion } = require('./ibkrTradeClassification');
const resolutor = require('./ibkrAssetResolver');
const { CotizacionesNoDisponibles } = require('./ibkrTickerCheck');

const { CAUSAS_DE_LECTURA } = config;

/** Causas de IBKR que dejan la conexión en «requiere renovar» (1012, 1015). */
const CAUSAS_TOKEN_RECHAZADO = ['tokenVencido', 'tokenInvalido'];

/**
 * Un fallo que detiene la lectura en este tramo.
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
 * ¿Es este documento la lectura y el tramo que se están corriendo?
 *
 * @param {object|null} actual
 * @param {{readId: string, chunkIndex: number}} lectura
 * @returns {boolean}
 */
function esElTramo(actual, { readId, chunkIndex }) {
  return Boolean(actual) && actual.readId === readId && (actual.chunkIndex || 0) === chunkIndex;
}

/**
 * Pasa el tramo de `enCola` a `leyendo` si sigue siendo el vigente. Los
 * disparadores de Firestore pueden repetir un evento: la transacción hace que
 * el mismo tramo se corra una sola vez (DT-2).
 *
 * @param {object} lectura
 * @param {string} ahora - ISO
 * @returns {Promise<boolean>}
 */
async function tomarTramo(lectura, ahora) {
  const ref = lecturasRepo.refLectura(lectura.connectionId);
  return admin.firestore().runTransaction(async (tx) => {
    const snapshot = await tx.get(ref);
    const actual = snapshot.exists ? snapshot.data() : null;
    if (!esElTramo(actual, lectura) || actual.status !== 'enCola') return false;
    tx.set(ref, { ...actual, status: 'leyendo', startedAt: actual.startedAt || ahora, heartbeatAt: ahora });
    return true;
  });
}

/**
 * ¿El tramo sigue siendo el vigente? Si el usuario desconectó, o si la
 * lectura dejó de avanzar y se inició otra, este tramo no debe escribir.
 *
 * @param {object} lectura
 * @returns {Promise<boolean>}
 */
async function sigueVigente(lectura) {
  const snapshot = await lecturasRepo.refLectura(lectura.connectionId).get();
  return esElTramo(snapshot.exists ? snapshot.data() : null, lectura);
}

/**
 * Tramo 0: la conexión debe ser utilizable (RN-8.2-J). Guarda la instantánea
 * con la que correrán todos los tramos (DT-5).
 *
 * @param {object} lectura
 * @param {Date} ahora
 * @returns {Promise<{tokenCiphertext: string, queryId: string, assignedAccounts: string[], accountsInQuery: string[]}>}
 * @throws {LecturaFallida}
 */
async function crearInstantanea(lectura, ahora) {
  const conexion = (await conexionesRepo.leerConexiones(lectura.userId))[lectura.connectionId];
  if (!conexion) throw new LecturaFallida(CAUSAS_DE_LECTURA.conexionNoUtilizable);

  const cuentasActivas = await conexionesRepo.cuentasDePortafolioActivas(lectura.userId);
  const estado = reglas.estadoDeConexion(conexion, { hoy: reglas.hoyEnZona(ahora), cuentasActivas });
  if (!reglas.esUtilizable(estado)) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.conexionNoUtilizable, { estado });
  }

  const secreto = await conexionesRepo.refSecreto(lectura.connectionId).get();
  if (!secreto.exists || secreto.data().userId !== lectura.userId) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.conexionNoUtilizable);
  }

  const instantanea = {
    readId: lectura.readId,
    tokenCiphertext: secreto.data().tokenCiphertext,
    queryId: conexion.queryId,
    assignedAccounts: (conexion.accounts || [])
      .filter((cuenta) => cuenta.portfolioAccountId && cuentasActivas.has(cuenta.portfolioAccountId))
      .map((cuenta) => cuenta.accountId),
    accountsInQuery: [],
  };
  await lecturasRepo.refInstantanea(lectura.connectionId).set(instantanea);
  return instantanea;
}

/**
 * Tramos siguientes: la instantánea de esta lectura.
 *
 * @param {object} lectura
 * @returns {Promise<object>}
 * @throws {LecturaFallida}
 */
async function leerInstantanea(lectura) {
  const snapshot = await lecturasRepo.refInstantanea(lectura.connectionId).get();
  if (!snapshot.exists || snapshot.data().readId !== lectura.readId) {
    throw new LecturaFallida(CAUSAS_DE_LECTURA.conexionNoUtilizable);
  }
  return snapshot.data();
}

/**
 * Descifra el *token* de la instantánea y pide a IBKR el informe del tramo.
 *
 * @param {object} lectura
 * @param {{tokenCiphertext: string, queryId: string}} instantanea
 * @param {{desde: string, hasta: string}} tramo
 * @param {{esperar?: (ms: number) => Promise<void>}} opciones
 * @returns {Promise<string>} El XML del informe.
 * @throws {LecturaFallida}
 */
async function pedirInforme(lectura, instantanea, tramo, { esperar }) {
  let token = null;
  try {
    token = await boveda.descifrarToken(instantanea.tokenCiphertext);
    const tokenHash = presupuesto.hashDeToken(token);
    const respuesta = await flex.obtenerInforme({
      token,
      queryId: instantanea.queryId,
      periodo: tramo,
      reservar: () => presupuesto.reservarConEspera(tokenHash, esperar ? { esperar } : {}),
    });
    if (respuesta.formato !== 'xml') throw new LecturaFallida(CAUSAS_DE_LECTURA.formatoNoXml);
    return respuesta.contenido;
  } catch (error) {
    if (error instanceof LecturaFallida) throw error;
    if (error instanceof flex.IbkrFlexError) {
      console.warn(`[ibkrReadService] readId: ${lectura.readId}, tramo ${lectura.chunkIndex}, IBKR rechazó: ${error.causa} (${error.codigoIbkr ?? '-'})${error.detalle ? ` [${error.detalle}]` : ''}`);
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
 * @param {string} desde - `YYYY-MM-DD` elegido por el usuario: no se guarda nada anterior.
 * @param {Set<string>} asignadas - Cuentas de IBKR asignadas.
 * @param {string} [periodoDesde] - Primer día que el informe debe cubrir (el
 *   del tramo). Si IBKR ignorara `fd`, el informe empezaría después.
 * @returns {{operaciones: object[], periodo: {desde: string, hasta: string}|null, cuentas: string[], sinIdentificador: number}}
 * @throws {LecturaFallida}
 */
function operacionesAGuardar(xml, desde, asignadas, periodoDesde = desde) {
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
  // DT-2 (HU 8.2.1): si el informe empieza después de lo pedido, lo leído
  // estaría incompleto sin que el usuario lo sepa. Mejor no guardar nada.
  if (leido.periodo && leido.periodo.desde > periodoDesde) {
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
 * HU 8.4.1 — Resuelve el activo de las operaciones del tramo y las clasifica
 * con él (RN-8.4-A, RN-8.4.1-A).
 *
 * @param {string} userId
 * @param {object[]} operaciones - Las de `operacionesAGuardar`.
 * @param {string} prefijo - Del log.
 * @returns {Promise<{operaciones: object[], aprender: object[]}>}
 * @throws {LecturaFallida} `cotizacionesNoDisponibles` si no se pudo comprobar ningún activo.
 */
async function resolverYClasificar(userId, operaciones, prefijo) {
  let resolucion;
  try {
    resolucion = await resolutor.resolverActivos(userId, operaciones);
  } catch (error) {
    if (error instanceof CotizacionesNoDisponibles) {
      console.warn(`${prefijo}, el servicio de cotizaciones no respondió al comprobar los activos: ${error.message}`);
      throw new LecturaFallida(CAUSAS_DE_LECTURA.cotizacionesNoDisponibles);
    }
    throw error;
  }
  const resumen = resolutor.resumenDeResolucion(resolucion.operaciones);
  console.log(`${prefijo}, activos: ${resumen.memoria} por tu memoria, ${resumen.automatico} automáticos, ${resumen.sinActivo} sin equivalencia`);
  return {
    operaciones: resolucion.operaciones.map((operacion) => ({ ...operacion, ...clasificarOperacion(operacion) })),
    aprender: resolucion.aprender,
  };
}

/**
 * HU 8.4.1 — Guarda por instrumento lo aprendido (Escenario 1). No detiene la
 * lectura si falla: lo leído ya está guardado y la siguiente lectura lo vuelve a
 * aprender, porque la memoria por símbolo sigue resolviéndolo.
 *
 * @param {string} userId
 * @param {object[]} aprender
 * @param {string} prefijo
 */
async function aprenderSinDetener(userId, aprender, prefijo) {
  try {
    const guardadas = await resolutor.guardarAprendido(userId, aprender);
    if (guardadas > 0) console.log(`${prefijo}, ${guardadas} equivalencias guardadas por instrumento`);
  } catch (error) {
    console.warn(`${prefijo}, no se pudo guardar lo aprendido por instrumento: ${error && error.name}: ${error && error.message}`);
  }
}

/**
 * Las pendientes de la bandeja, si el tramo las recontó (HU 8.3.1, DT-3). Un
 * tramo saltado no guarda nada y no las toca.
 *
 * @param {Record<string, number>|undefined} pendientes
 * @returns {object}
 */
function conPendientes(pendientes) {
  return pendientes ? { pendingByAccount: pendientes } : {};
}

/**
 * Deja el siguiente tramo en cola: la escritura dispara el *worker* (DT-2).
 *
 * @param {object} lectura
 * @param {{hasta: string|null, cantidad: number, cuentas: string[], pendientes?: Record<string, number>}} avance
 *   `hasta` es `null` si el tramo se saltó sin leer nada.
 * @param {string} ahora - ISO
 * @returns {Promise<boolean>} `false` si la lectura ya no es la vigente.
 */
async function pasarAlSiguienteTramo(lectura, { hasta, cantidad, cuentas, pendientes }, ahora) {
  const refLectura = lecturasRepo.refLectura(lectura.connectionId);
  const refInstantanea = lecturasRepo.refInstantanea(lectura.connectionId);

  return admin.firestore().runTransaction(async (tx) => {
    const [lecturaSnap, instantaneaSnap] = await Promise.all([tx.get(refLectura), tx.get(refInstantanea)]);
    const actual = lecturaSnap.exists ? lecturaSnap.data() : null;
    if (!esElTramo(actual, lectura) || !instantaneaSnap.exists) return false;

    const instantanea = instantaneaSnap.data();
    tx.set(refInstantanea, { ...instantanea, accountsInQuery: unir(instantanea.accountsInQuery, cuentas) });
    tx.set(refLectura, {
      ...actual,
      status: 'enCola',
      chunkIndex: lectura.chunkIndex + 1,
      readUntil: hasta,
      count: (actual.count || 0) + cantidad,
      heartbeatAt: ahora,
      ...conPendientes(pendientes),
    });
    return true;
  });
}

/**
 * Cierra la lectura como completa, con su resumen (RN-8.2-H, DT-9) y las
 * cuentas nuevas de la consulta en la conexión (RN-8.2.1-E). Borra la
 * instantánea.
 *
 * @param {object} lectura
 * @param {{hasta: string, cantidad: number, cuentas: string[], summary: object, pendientes?: Record<string, number>}} resultado
 * @param {string} ahora - ISO
 * @returns {Promise<number|null>} Las operaciones de toda la lectura, o `null`
 *   si ya no es la vigente.
 */
async function cerrarComoCompleta(lectura, { hasta, cantidad, cuentas, summary, pendientes }, ahora) {
  const { userId, connectionId } = lectura;
  const refLectura = lecturasRepo.refLectura(connectionId);
  const refInstantanea = lecturasRepo.refInstantanea(connectionId);
  const refConexiones = conexionesRepo.refConexiones(userId);

  return admin.firestore().runTransaction(async (tx) => {
    const [lecturaSnap, instantaneaSnap, conexionesSnap] = await Promise.all([
      tx.get(refLectura), tx.get(refInstantanea), tx.get(refConexiones),
    ]);
    const actual = lecturaSnap.exists ? lecturaSnap.data() : null;
    if (!esElTramo(actual, lectura)) return null;

    const total = (actual.count || 0) + cantidad;
    const cuentasDeLaConsulta = unir(instantaneaSnap.exists ? instantaneaSnap.data().accountsInQuery : [], cuentas);

    tx.delete(refInstantanea);
    tx.set(refLectura, {
      ...actual,
      status: 'terminada',
      finishedAt: ahora,
      heartbeatAt: ahora,
      readUntil: hasta,
      count: total,
      error: null,
      summary,
      ...conPendientes(pendientes),
      accountsInQuery: cuentasDeLaConsulta,
      lastSuccess: { at: ahora, from: actual.from, to: hasta, count: total },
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
    return total;
  });
}

/**
 * Cierra la lectura por un tramo fallido: `incompleta` (conserva lo leído y
 * dice hasta dónde) o `fallida` («rechazada»), según `desenlaceDelFallo`. Con
 * el *token* rechazado, la conexión pasa a «requiere renovar» (RN-8.2.3-A).
 * Borra la instantánea.
 *
 * @param {object} lectura
 * @param {LecturaFallida} fallo
 * @param {string} ahora - ISO
 * @returns {Promise<string|null>} El estado final, o `null` si ya no es la vigente.
 */
async function cerrarPorFallo(lectura, fallo, ahora) {
  const { userId, connectionId, chunkIndex } = lectura;
  const refLectura = lecturasRepo.refLectura(connectionId);
  const refConexiones = conexionesRepo.refConexiones(userId);
  const tokenRechazado = CAUSAS_TOKEN_RECHAZADO.includes(fallo.causa);
  const estado = reglas.desenlaceDelFallo(fallo.causa, chunkIndex);

  return admin.firestore().runTransaction(async (tx) => {
    const [lecturaSnap, conexionesSnap] = await Promise.all([tx.get(refLectura), tx.get(refConexiones)]);
    const actual = lecturaSnap.exists ? lecturaSnap.data() : null;
    if (!esElTramo(actual, lectura)) return null;

    tx.delete(lecturasRepo.refInstantanea(connectionId));
    tx.set(refLectura, {
      ...actual,
      status: estado,
      finishedAt: ahora,
      heartbeatAt: ahora,
      error: { causa: fallo.causa, ...fallo.extra },
    });

    const conexiones = conexionesRepo.conexionesDe(conexionesSnap);
    if (tokenRechazado && conexiones[connectionId]) {
      tx.set(refConexiones, {
        userId,
        connections: { ...conexiones, [connectionId]: { ...conexiones[connectionId], tokenRejectedAt: ahora } },
      });
    }
    return estado;
  });
}

/**
 * @param {string[]} [a]
 * @param {string[]} [b]
 * @returns {string[]} Sin repetidos, en orden de aparición.
 */
function unir(a = [], b = []) {
  return [...new Set([...(a || []), ...(b || [])])];
}

/**
 * Corre un tramo de una lectura. Nunca lanza: todo fallo queda en la lectura.
 *
 * @param {{userId: string, connectionId: string, readId: string, from: string, to: string, chunkIndex: number, readUntil?: string|null}} lectura
 * @param {{ahora?: () => Date, esperar?: (ms: number) => Promise<void>}} [opciones]
 *   `esperar`: cómo se espera el cupo del presupuesto (los tests no duermen).
 * @returns {Promise<{desenlace: 'descartada'|'siguiente'|'terminada'|'incompleta'|'fallida', causa?: string, cantidad?: number}>}
 */
async function ejecutarTramo(lectura, { ahora = () => new Date(), esperar } = {}) {
  const { userId, connectionId, readId, chunkIndex } = lectura;
  const prefijo = `[ibkrReadService] userId: ${userId}, connectionId: ${connectionId}, readId: ${readId}, tramo: ${chunkIndex}`;

  if (!(await tomarTramo(lectura, ahora().toISOString()))) {
    console.log(`${prefijo}, descartado: ya no es el tramo vigente`);
    return { desenlace: 'descartada' };
  }

  try {
    const tramos = reglas.tramosDeLectura(lectura.from, lectura.to);
    const tramo = tramos[chunkIndex];
    if (!tramo) throw new LecturaFallida(CAUSAS_DE_LECTURA.errorInterno);

    const instantanea = chunkIndex === 0 ? await crearInstantanea(lectura, ahora()) : await leerInstantanea(lectura);
    if (!(await acceso.tienePlan(userId))) throw new LecturaFallida(CAUSAS_DE_LECTURA.sinPlan);

    let xml;
    try {
      xml = await pedirInforme(lectura, instantanea, tramo, { esperar });
    } catch (error) {
      if (error instanceof LecturaFallida && reglas.saltarTramoSinExtracto(error.extra.codigoIbkr, lectura, tramos.length)) {
        return saltarTramo(lectura, tramo, tramos.length, prefijo, ahora().toISOString());
      }
      throw error;
    }
    const leidas = operacionesAGuardar(
      xml, lectura.from, new Set(instantanea.assignedAccounts), tramo.desde,
    );
    const { periodo, cuentas, sinIdentificador } = leidas;
    if (sinIdentificador > 0) {
      console.warn(`${prefijo}, ${sinIdentificador} ejecuciones sin Trade ID no se guardaron`);
    }
    const { operaciones, aprender } = await resolverYClasificar(userId, leidas.operaciones, prefijo);

    if (!(await sigueVigente(lectura))) {
      console.log(`${prefijo}, descartado antes de guardar: la lectura ya no es la vigente`);
      return { desenlace: 'descartada' };
    }
    const momento = ahora().toISOString();
    await lecturasRepo.guardarOperaciones(connectionId, operaciones, momento);
    await aprenderSinDetener(userId, aprender, prefijo);
    const pendientes = await lecturasRepo.pendientesPorCuenta(connectionId);

    const hasta = (periodo && periodo.hasta && periodo.hasta < tramo.hasta) ? periodo.hasta : tramo.hasta;
    const avance = { hasta, cantidad: operaciones.length, cuentas, pendientes };
    const esElUltimo = chunkIndex === tramos.length - 1;
    const resultado = esElUltimo
      ? await cerrarComoCompleta(lectura, {
        ...avance,
        summary: await lecturasRepo.resumenDeOperaciones(connectionId, instantanea.assignedAccounts),
      }, momento)
      : await pasarAlSiguienteTramo(lectura, avance, momento);

    if (resultado === null || resultado === false) {
      await limpiarSiSeDesconecto(lectura, prefijo);
      return { desenlace: 'descartada' };
    }
    if (!esElUltimo) {
      console.log(`${prefijo}, ${operaciones.length} operaciones del ${tramo.desde} al ${hasta}; sigue el tramo ${chunkIndex + 1} de ${tramos.length}`);
      return { desenlace: 'siguiente', cantidad: operaciones.length };
    }
    console.log(`${prefijo}, completa: ${resultado} operaciones del ${lectura.from} al ${hasta}`);
    return { desenlace: 'terminada', cantidad: resultado };
  } catch (error) {
    const fallo = error instanceof LecturaFallida ? error : new LecturaFallida(CAUSAS_DE_LECTURA.errorInterno);
    if (!(error instanceof LecturaFallida)) {
      console.error(`${prefijo}, error inesperado: ${error && error.name}: ${error && error.message}`);
    }
    let estado = null;
    try {
      estado = await cerrarPorFallo(lectura, fallo, ahora().toISOString());
    } catch (cierre) {
      console.error(`${prefijo}, no se pudo cerrar la lectura: ${cierre && cierre.message}`);
    }
    if (!estado) return { desenlace: 'descartada' };
    console.log(`${prefijo}, ${estado}: ${fallo.causa}`);
    return { desenlace: estado, causa: fallo.causa };
  }
}

/**
 * Un tramo anterior a la apertura de la cuenta: no hay nada que guardar, se
 * pasa al siguiente sin marcar nada como leído (`saltarTramoSinExtracto`).
 *
 * @param {object} lectura
 * @param {{desde: string, hasta: string}} tramo
 * @param {number} totalDeTramos
 * @param {string} prefijo
 * @param {string} ahora - ISO
 * @returns {Promise<{desenlace: 'siguiente'|'descartada', cantidad?: number}>}
 */
async function saltarTramo(lectura, tramo, totalDeTramos, prefijo, ahora) {
  if (!(await pasarAlSiguienteTramo(lectura, { hasta: null, cantidad: 0, cuentas: [] }, ahora))) {
    return { desenlace: 'descartada' };
  }
  console.log(`${prefijo}, IBKR no tiene extracto del ${tramo.desde} al ${tramo.hasta} (la cuenta aún no existía); sigue el tramo ${lectura.chunkIndex + 1} de ${totalDeTramos}`);
  return { desenlace: 'siguiente', cantidad: 0 };
}

/**
 * Si el usuario desconectó mientras se guardaba el tramo, lo recién guardado
 * quedó sin lectura: se borra (RN-8.2.3-B). Si la lectura existe pero es otra
 * (se inició una nueva), no se toca nada.
 *
 * @param {object} lectura
 * @param {string} prefijo
 */
async function limpiarSiSeDesconecto(lectura, prefijo) {
  const snapshot = await lecturasRepo.refLectura(lectura.connectionId).get();
  if (snapshot.exists) {
    console.log(`${prefijo}, descartado al cerrar: otra lectura la reemplazó`);
    return;
  }
  await lecturasRepo.borrarLecturas(lectura.connectionId);
  console.log(`${prefijo}, se desconectó durante el tramo: se borró lo leído`);
}

module.exports = {
  LecturaFallida,
  CAUSAS_TOKEN_RECHAZADO,
  operacionesAGuardar,
  ejecutarTramo,
};
