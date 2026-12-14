/**
 * HU 8.2.1 — Quien lee las operaciones de IBKR cuando el usuario ya se fue.
 *
 * Se dispara cuando `startRead` deja una lectura en cola en
 * `ibkrReads/{connectionId}` y la corre hasta el final, con independencia de
 * lo que haga el navegador: si el usuario cierra la página, la lectura
 * termina igual y su resultado aparece la próxima vez (Escenario 7, DT-1).
 *
 * **Por qué un disparador de Firestore.** Una callable que el navegador
 * abandona puede quedarse sin CPU en Cloud Run a mitad de la lectura.
 * `onDocumentWritten` ya está en la lista del estándar §4.7 desde la HU 5.2
 * (`copilotWorker.js`), de la que se toma la forma.
 *
 * El documento es uno por conexión, así que una lectura nueva **actualiza** el
 * mismo documento: por eso `onDocumentWritten` y por eso la guarda mira que
 * el `readId` haya cambiado. Las escrituras de la propia lectura (`leyendo`,
 * `terminada`) vuelven a disparar la función y la guarda las descarta.
 *
 * HU 8.2.3 (DT-2): cada invocación corre **un tramo**. Al terminarlo, el
 * servicio deja el siguiente en cola (`chunkIndex + 1`) y esa escritura vuelve
 * a disparar esta función. Así una lectura de cinco tramos no depende de una
 * sola invocación con tope de tiempo (lección de las HU 6.3 y 6.16), y no hace
 * falta otra cola ni otra función.
 *
 * @module services/ibkr/ibkrReadWorker
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T6)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T7)
 */

const { onDocumentWritten } = require('firebase-functions/v2/firestore');
const { defineSecret } = require('firebase-functions/params');
const { LECTURAS } = require('./ibkrReadsRepository');
const lecturaService = require('./ibkrReadService');

/** DT-7 (HU 8.1): las peticiones a IBKR salen por el relevo de AWS. */
const cfServiceToken = defineSecret('CF_SERVICE_TOKEN');

/**
 * 300 s por tramo (DT-3): hasta 70 s esperando cupo del presupuesto por
 * *token*, unos 2 minutos de consulta a IBKR en el peor caso (el envío, 60 s
 * de espera del informe y la última descarga) y el guardado. El bloqueo de la
 * lectura dura 6 minutos desde el último avance: más que este tope.
 * `retry: false`: reintentar sería otra consulta a IBKR que el usuario no pidió
 * (RN-8.2.3-A, sin reintentos automáticos).
 */
const FUNCTION_CONFIG = {
  document: `${LECTURAS}/{connectionId}`,
  memory: '256MiB',
  timeoutSeconds: 300,
  maxInstances: 5,
  minInstances: 0,
  retry: false,
  secrets: [cfServiceToken],
};

/**
 * ¿Esta escritura pone en cola una lectura nueva o su siguiente tramo?
 *
 * @param {object|null} antes
 * @param {object|null} despues
 * @returns {boolean}
 */
function esLanzamiento(antes, despues) {
  if (!despues || despues.status !== 'enCola' || !despues.readId) return false;
  if (!antes || antes.readId !== despues.readId) return true;
  return (antes.chunkIndex || 0) !== (despues.chunkIndex || 0);
}

const ibkrReadWorker = onDocumentWritten(FUNCTION_CONFIG, async (event) => {
  const antes = event.data && event.data.before.exists ? event.data.before.data() : null;
  const despues = event.data && event.data.after.exists ? event.data.after.data() : null;

  if (!esLanzamiento(antes, despues)) return;

  const lectura = {
    userId: despues.userId,
    connectionId: event.params.connectionId,
    readId: despues.readId,
    from: despues.from,
    to: despues.to,
    chunkIndex: despues.chunkIndex || 0,
    readUntil: despues.readUntil || null,
  };
  const resultado = await lecturaService.ejecutarTramo(lectura);
  console.log(`[ibkrReadWorker] Lectura ${lectura.readId}, tramo ${lectura.chunkIndex}: ${resultado.desenlace}`);
});

module.exports = { ibkrReadWorker, esLanzamiento, FUNCTION_CONFIG };
