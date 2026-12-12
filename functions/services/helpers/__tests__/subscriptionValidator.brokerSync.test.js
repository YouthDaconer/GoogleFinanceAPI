/**
 * HU 8.1 (DT-1) — `validateFeatureAccess` completa la copia de funciones con
 * las del plan vigente.
 *
 * La copia `subscription.features` se escribe al suscribirse: quien ya era Pro
 * antes de la HU 8.1 no tiene `hasBrokerSync` en ella. El navegador ya la
 * completa con el plan (`hooks/useSubscription.ts`); el servidor hace lo mismo
 * para no negarle lo que la pantalla le ofrece, sin migrar copias.
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (DT-1, T6)
 */

const mockUserGet = jest.fn();
jest.mock('firebase-admin/firestore', () => ({
  getFirestore: () => ({
    collection: () => ({ doc: () => ({ get: mockUserGet }) }),
  }),
}));

jest.mock('../../payment/planFeatures', () => {
  const real = jest.requireActual('../../payment/planFeatures');
  return { getPlanFeatures: async (planId) => real.PLAN_FEATURES_FALLBACK[planId] || real.PLAN_FEATURES_FALLBACK.free };
});

const { validateFeatureAccess, effectiveFeaturesOf } = require('../subscriptionValidator');

/** Copia de funciones de un Pro suscrito antes de la HU 8.1: 21 claves, sin hasBrokerSync. */
const copiaAnteriorPro = (overrides = {}) => ({
  hasImport: true, hasAiInsights: true, hasRiskMetrics: true, maxAccounts: 999999, ...overrides,
});

const usuario = (subscription) => mockUserGet.mockResolvedValue({ data: () => ({ subscription }) });

describe('validateFeatureAccess — hasBrokerSync (HU 8.1, DT-1, RN-8.1-J)', () => {
  it('un Pro con la copia anterior a la HU 8.1 tiene acceso (QA-21)', async () => {
    usuario({ planId: 'pro', status: 'active', features: copiaAnteriorPro() });

    await expect(validateFeatureAccess('u-pro', 'hasBrokerSync')).resolves.toBeUndefined();
  });

  it('un Lifetime con la copia anterior tiene acceso (QA-21)', async () => {
    usuario({ planId: 'lifetime', status: 'active', features: copiaAnteriorPro() });

    await expect(validateFeatureAccess('u-life', 'hasBrokerSync')).resolves.toBeUndefined();
  });

  it('un Free con su copia no tiene acceso (QA-22)', async () => {
    usuario({ planId: 'free', status: 'active', features: { hasImport: true, maxAccounts: 2 } });

    await expect(validateFeatureAccess('u-free', 'hasBrokerSync')).rejects.toMatchObject({ code: 'permission-denied' });
  });

  it('sin suscripción se aplica el plan gratuito', async () => {
    usuario(undefined);

    await expect(validateFeatureAccess('u-nuevo', 'hasBrokerSync')).rejects.toMatchObject({ code: 'permission-denied' });
  });

  it('lo que la copia trae manda sobre el plan', async () => {
    usuario({ planId: 'pro', status: 'active', features: copiaAnteriorPro({ hasBrokerSync: false }) });

    await expect(validateFeatureAccess('u-pro', 'hasBrokerSync')).rejects.toMatchObject({ code: 'permission-denied' });
  });

  it('la importación no cambia: un Free con hasImport en su copia sigue importando', async () => {
    usuario({ planId: 'free', status: 'active', features: { hasImport: true } });

    await expect(validateFeatureAccess('u-free', 'hasImport')).resolves.toBeUndefined();
  });
});

describe('effectiveFeaturesOf', () => {
  it('completa la copia con las claves que le faltan del plan vigente', async () => {
    const efectivas = await effectiveFeaturesOf({ planId: 'pro', features: copiaAnteriorPro({ maxAccounts: 7 }) });

    expect(efectivas.hasBrokerSync).toBe(true);
    expect(efectivas.maxAccounts).toBe(7);
  });
});
