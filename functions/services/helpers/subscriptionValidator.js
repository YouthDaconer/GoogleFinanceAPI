/**
 * GATE-006: Subscription Validator — Validación de features por plan
 *
 * Helper reutilizable para Cloud Functions que verifican acceso a features premium.
 * Usa admin SDK (bypasa Security Rules).
 *
 * @module services/helpers/subscriptionValidator
 */

const { getFirestore } = require("firebase-admin/firestore");
const { HttpsError } = require("firebase-functions/v2/https");
const { getPlanFeatures } = require("../payment/planFeatures");

const db = getFirestore();

/**
 * Las funciones efectivas de una suscripción.
 *
 * HU 8.1 (DT-1): la copia guardada en `subscription.features` se completa con
 * las del plan vigente, igual que hace el navegador (`hooks/useSubscription.ts`).
 * La copia se escribe al suscribirse, así que una función nueva del plan
 * (`hasBrokerSync`) no está en la copia de quien ya era Pro: sin completarla,
 * el servidor le negaría lo que la pantalla le ofrece. Lo que la copia sí trae
 * manda, como hasta ahora.
 *
 * @param {object|undefined} subscription
 * @returns {Promise<object>}
 */
async function effectiveFeaturesOf(subscription) {
  const features = subscription?.features;
  if (!features) return getPlanFeatures('free');
  return { ...(await getPlanFeatures(subscription.planId || 'free')), ...features };
}

async function validateFeatureAccess(userId, featureKey) {
  const userDoc = await db.collection("userData").doc(userId).get();
  const effectiveFeatures = await effectiveFeaturesOf(userDoc.data()?.subscription);

  if (!effectiveFeatures[featureKey]) {
    throw new HttpsError(
      "permission-denied",
      "Esta funcionalidad requiere un plan Pro activo."
    );
  }
}

async function validateQuantityLimit(userId, featureKey, collection, countFilters = {}) {
  const userDoc = await db.collection("userData").doc(userId).get();
  const userLimit = userDoc.data()?.subscription?.features?.[featureKey];
  const freeFeatures = await getPlanFeatures("free");
  const limit = userLimit ?? freeFeatures[featureKey];

  let query = db.collection(collection).where("userId", "==", userId);
  for (const [key, value] of Object.entries(countFilters)) {
    query = query.where(key, "==", value);
  }

  const countResult = await query.count().get();
  if (countResult.data().count >= limit) {
    throw new HttpsError(
      "resource-exhausted",
      `Límite de ${limit} alcanzado. Actualiza a Pro para acceso ilimitado.`
    );
  }
}

module.exports = { validateFeatureAccess, validateQuantityLimit, effectiveFeaturesOf };
