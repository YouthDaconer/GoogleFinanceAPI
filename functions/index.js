require('dotenv').config();
const { onRequest } = require("firebase-functions/v2/https");
const { defineSecret } = require("firebase-functions/params");
const httpApp = require('./httpApi');

// Función unificada EOD que calcula performance y riesgo del portafolio
const { unifiedMarketDataUpdate } = require('./services/unifiedMarketDataUpdate');

// LATE-REG-003: Reconciliación automática de performance stale
const { reconcileStalePerformance } = require('./services/reconcileStalePerformance');

// PERF-SNAP-028: Snapshot lifecycle cleanup & archival
const { scheduledSnapshotCleanup, scheduledSnapshotArchival } = require('./services/snapshotCleanup');
const { scheduledAlertRetention } = require('./services/alertRetention');
const { scheduledDataRetention } = require('./services/retention/retentionScheduled');

/**
 * SEC-TOKEN-001: Secret para autenticación server-to-server con API finance-query
 * Usado por httpApi para endpoints /quotes, /simple-quotes, /search, etc.
 * 
 * @see docs/architecture/SEC-TOKEN-001-api-security-hardening-plan.md
 */
const cfServiceToken = defineSecret('CF_SERVICE_TOKEN');

const processDividendPayments = require('./services/processDividendPayments');
const marketStatusService = require('./services/marketStatusService');

// COST-OPT-004: Funciones optimizadas para datos de mercado (reemplazan saveAllIndicesAndSectorsHistoryData)
const { 
  saveIndicesHistoryData, 
  saveSectorsSnapshot,
  updateRiskFreeRate
} = require("./services/marketDataScheduled");

// RBAC-001: Auth Triggers para asignar Custom Claims a nuevos usuarios
// NOTA: beforeUserCreated (Blocking Functions) requiere GCIP habilitado
// Para proyectos con Firebase Auth estándar, los claims se asignan manualmente
// via scripts/set-admin-claims.js o los usuarios sin claims son tratados como 'user'
// const { onUserCreate } = require('./triggers/authTriggers');

// DEPRECATED: Función legacy - mantener comentada para referencia
// const { saveAllIndicesAndSectorsHistoryData } = require("./services/saveAllIndicesAndSectorsHistoryData");

// Calcular semanalmente el porcentaje de semanas rentables
const { onSchedule } = require("firebase-functions/v2/scheduler");
const { calculateProfitableWeeks } = require('./services/calculateProfitableWeeks');

// DEPRECATED: Cloud Functions Callable para operaciones de assets (REF-002)
// Consolidadas en portfolioOperations (SCALE-CF-001) - ya no se requiere este import
// const assetOperations = require('./services/assetOperations');

// DEPRECATED: Cloud Function Callable para precios filtrados por usuario (OPT-001)
// Consolidada en queryOperations (SCALE-CF-001) - ya no se requiere este import
// const userPricesService = require('./services/userPricesService');

// Cloud Function Callable para rendimientos históricos pre-calculados (OPT-002)
const historicalReturnsService = require('./services/historicalReturnsService');

// Cloud Function Callable para índices históricos pre-calculados (OPT-009)
const indexHistoryService = require('./services/indexHistoryService');

// Configuración para habilitar la recolección de basura explícita
// Solo funciona cuando se ejecuta con --expose-gc
try {
  if (!global.gc) {
    console.warn('⚠️ La recolección de basura explícita no está disponible. Considera usar la flag --expose-gc al iniciar Node.');
  } else {
    console.log('✅ Recolección de basura explícita disponible.');
  }
} catch (e) {
  console.warn('⚠️ Error al verificar la recolección de basura:', e.message);
}

// Configuraciones para la función de Firebase
const runtimeOpts = {
  timeoutSeconds: 540,
  minInstances: 0,
  concurrency: 80,
  maxInstanceConcurrency: 1, // Limitar a una solicitud por instancia para evitar problemas de memoria
};

// Configuración específica para el endpoint de procesamiento de Excel
const etfProcessingOpts = {
  ...runtimeOpts,
  maxInstances: 10,
  maxRequestsPerInstance: 10,
  // Configuración importante para manejar cargas de archivos en Firebase Functions
  ingressSettings: "ALLOW_ALL",
  // Añadimos un tiempo máximo para que Firebase permita completar la carga
  timeoutSeconds: 500, // 8.3 minutos
  // Añadir ajustes específicos para subidas de archivos
  upload: {
    maxUploadSize: "30MB", // Limitar tamaño de subida a 30MB
    maxUploadTime: "7m", // Tiempo máximo para cargar un archivo
  },
  // Sin instancias mínimas para evitar cargos continuos
  minInstances: 0, 
  cpu: 1, // Asignar 1 CPU completo
  secrets: [cfServiceToken],  // SEC-TOKEN-001: Binding del secret para API auth
};

// Exportar la app HTTP con las configuraciones específicas
exports.app = onRequest(etfProcessingOpts, httpApp);

// ============================================================================
// DEPRECATED - OPT-DEMAND-302
// ============================================================================
/**
 * @deprecated OPT-DEMAND-302: Esta función está DEPRECADA desde 2026-01-15.
 * 
 * Reemplazada por:
 * - dailyEODSnapshot (precios/currencies - 2x/día)
 * - scheduledPortfolioCalculations (cálculos - 2x/día)
 * 
 * Se mantiene con schedule deshabilitado para posible rollback.
 * Se eliminará después de 2 semanas de estabilidad.
 */
exports.unifiedMarketDataUpdateV2 = unifiedMarketDataUpdate;

// ============================================================================
// COST-OPT-004: Funciones Optimizadas para Datos de Mercado
// ============================================================================

/**
 * Guarda datos históricos de índices de mercado (S&P 500, NASDAQ, etc.)
 * 
 * ANTES: Cada 10 min (48 ejecuciones/día) - saveAllIndicesAndSectorsHistoryData
 * AHORA: 2x/día (9:35 AM y 4:35 PM ET)
 * 
 * Ahorro: 96% menos ejecuciones
 * 
 * @see docs/architecture/firebase-cost-analysis-detailed.md
 */
exports.saveIndicesHistoryData = saveIndicesHistoryData;

/**
 * Guarda snapshot histórico de rendimiento sectorial al cierre del mercado
 * 
 * ANTES: Cada 10 min (48 ejecuciones/día) - saveAllIndicesAndSectorsHistoryData
 * AHORA: 1x/día (4:35 PM ET, solo cierre)
 * 
 * NOTA: El frontend ahora usa API Lambda directa (0 reads Firestore).
 * Esta función solo mantiene histórico para análisis futuro.
 * 
 * Ahorro: 98% menos ejecuciones
 * 
 * @see docs/architecture/firebase-cost-analysis-detailed.md
 */
exports.saveSectorsSnapshot = saveSectorsSnapshot;

/**
 * Actualiza la tasa libre de riesgo desde ^IRX / ^TNX
 * Schedule: 1x/día — 17:00 ET (L-V)
 * @see docs/architecture/RISK-METRICS-DYNAMIC-BENCHMARKS-analysis.md
 */
exports.updateRiskFreeRate = updateRiskFreeRate;

// DEPRECATED: Función legacy reemplazada por saveIndicesHistoryData + saveSectorsSnapshot
// exports.saveAllIndicesAndSectorsHistoryDataV2 = saveAllIndicesAndSectorsHistoryData;

exports.processDividendPaymentsV2 = processDividendPayments.processDividendPayments;
exports.scheduledMarketStatusUpdateV2 = marketStatusService.scheduledMarketStatusUpdate;
exports.scheduledMarketStatusUpdateTransitionsV2 = marketStatusService.scheduledMarketStatusUpdateTransitions;
exports.updateMarketStatusHttpV2 = marketStatusService.updateMarketStatusHttp;

// OPT-DEMAND-400-FIX: Sincronización de festivos de NYSE desde Finnhub
exports.scheduledHolidaySyncV2 = marketStatusService.scheduledHolidaySync;
exports.syncHolidaysHttpV2 = marketStatusService.syncHolidaysHttp;

// ============================================================================
// LATE-REG-003: Reconciliación de Performance Stale
// ============================================================================
/**
 * Recalcula portfolioPerformance para usuarios con datos marcados como stale
 * debido a transacciones retroactivas.
 * 
 * Schedule: 02:00 ET, martes a sábado
 * 
 * @see docs/architecture/LATE-REGISTRATION-001-retroactive-transactions-analysis.md
 */
exports.reconcileStalePerformance = reconcileStalePerformance;

// ============================================================================
// HU 6.3: El cierre nocturno termina siempre y avisa si alguien queda fuera
// ============================================================================
/**
 * El cierre nocturno repartido: una tarea por inversor, con su propio tiempo,
 * su propio reintento y su propio resultado.
 *
 * - `eodUserPerformanceTask`: calcula el rendimiento del día de UN inversor.
 *   Se encola desde `unifiedMarketDataUpdateV2` cuando `EOD_FANOUT_ENABLED`
 *   está encendido (apagado por defecto, D4/RN-6-H).
 * - `scheduledEodFinalization`: a las 00:20 ET Ma-Sa, ejecuta los pasos
 *   globales y avisa a operación si alguien quedó fuera (RN-6.3-N).
 *
 * @see platform-docs/stories/6.3-cierre-nocturno-termina-siempre/refinamiento.md (T3, T6)
 */
const { eodUserPerformanceTask } = require('./services/eodUserPerformanceTask');
const { scheduledEodFinalization } = require('./services/eodFinalizationScheduled');

exports.eodUserPerformanceTask = eodUserPerformanceTask;
exports.scheduledEodFinalization = scheduledEodFinalization;

// ============================================================================
// HU 6.16: El desglose de los ETF se guarda una vez y lo usan todas las consultas
// ============================================================================
/**
 * `etfBreakdownRefreshTask`: refresca aparte el desglose guardado de un ETF
 * vencido (más de 7 días). Lo encola el cálculo de la distribución, como mucho
 * una vez al día por ETF; el inversor no lo espera (RN-6.16-B).
 *
 * @see platform-docs/stories/6.16-desglose-etf-compartido/refinamiento.md (T3)
 */
const { etfBreakdownRefreshTask } = require('./services/etfBreakdown/etfBreakdownRefreshTask');

exports.etfBreakdownRefreshTask = etfBreakdownRefreshTask;

// ============================================================================
// HU 6.7: Un aviso de consumo el mismo día, antes de que llegue a la factura
// ============================================================================
/**
 * Cada 15 min mide lecturas, escrituras, almacenamiento y análisis de IA fuera
 * de cupo, y escribe `[CONSUMO-AVISO]` cuando uno cruza su umbral; las
 * políticas de `scripts/consumoAlerts.js` lo convierten en correo.
 * @see platform-docs/stories/6.7-aviso-consumo-antes-factura/refinamiento.md (T3)
 */
const { scheduledConsumptionWatch } = require('./services/consumption/consumptionWatchScheduled');

exports.scheduledConsumptionWatch = scheduledConsumptionWatch;

// ============================================================================
// PERF-SNAP-028: Snapshot Lifecycle Cleanup & Archival
// ============================================================================
/**
 * Deletes asset snapshots sold >365 days ago with no re-purchase.
 * Schedule: Sunday 03:00 ET
 * @see docs/stories/PERF-SNAP-028.story.md
 */
exports.scheduledSnapshotCleanup = scheduledSnapshotCleanup;

/**
 * Archives snapshots for users inactive >365 days to archivedSnapshots/.
 * Schedule: 1st of each month, 04:00 ET
 * @see docs/stories/PERF-SNAP-028.story.md
 */
exports.scheduledSnapshotArchival = scheduledSnapshotArchival;

/**
 * Purga userNotifications (>90d) y alertHistory (>365d), que hasta ahora
 * crecían sin límite.
 * Schedule: Sunday 05:00 ET
 * @see services/alertRetention.js
 */
exports.scheduledAlertRetention = scheduledAlertRetention;

/**
 * HU 6.10.1: plazos de conservación de los datos operativos. Retira, por
 * tandas, lo vencido de cada tipo que operación activó tras su ensayo en seco,
 * y deja constancia en dataRetentionRuns.
 * Schedule: diario 06:00 ET (fuera del cierre y la corrección nocturnos)
 * @see services/retention/retentionScheduled.js
 */
exports.scheduledDataRetention = scheduledDataRetention;

exports.weeklyProfitableWeeksCalculation = onSchedule({
  schedule: "every sunday 23:00",
  timeZone: "America/New_York",
  retryCount: 3,
  memory: "512MiB",  // OOM fix: default 256MiB se excedía (275 MiB usados)
}, async (event) => {
  try {
    console.log('Iniciando cálculo semanal de semanas rentables');
    await calculateProfitableWeeks();
    console.log('Cálculo semanal de semanas rentables completado con éxito');
    return null;
  } catch (error) {
    console.error('Error en cálculo semanal de semanas rentables:', error);
    return null;
  }
});

// ============================================================================
// Cloud Functions Callable - Operaciones de Assets (REF-002)
// ============================================================================
// DEPRECATED: Estas funciones fueron consolidadas en portfolioOperations (SCALE-CF-001)
// Mantenidas como comentario para referencia durante el período de transición
// TODO: Eliminar después de 2 semanas de uso exitoso (2025-01-07)

/*
 * Crea un nuevo asset con transacción de compra y actualización de balance atómicamente
 * @see docs/architecture/refactoring-analysis.md - Sección 1.1
 * @deprecated Use portfolioOperations({ action: 'createAsset', payload: {...} })
 */
// exports.createAsset = assetOperations.createAsset;

/*
 * Actualiza un asset existente con ajuste de balance
 * @deprecated Use portfolioOperations({ action: 'updateAsset', payload: {...} })
 */
// exports.updateAsset = assetOperations.updateAsset;

/*
 * Vende un asset existente (total o parcialmente)
 * @see docs/architecture/refactoring-analysis.md - Sección 1.2
 * @deprecated Use portfolioOperations({ action: 'sellAsset', payload: {...} })
 */
// exports.sellAsset = assetOperations.sellAsset;

/*
 * Vende unidades de múltiples lotes del mismo ticker usando FIFO
 * @see docs/architecture/refactoring-analysis.md - Sección 1.3
 * @deprecated Use portfolioOperations({ action: 'sellPartialAssetsFIFO', payload: {...} })
 */
// exports.sellPartialAssetsFIFO = assetOperations.sellPartialAssetsFIFO;

/*
 * Registra una transacción de efectivo (ingreso o egreso)
 * @see docs/architecture/refactoring-analysis.md - Sección 1.4
 * @deprecated Use portfolioOperations({ action: 'addCashTransaction', payload: {...} })
 */
// exports.addCashTransaction = assetOperations.addCashTransaction;

/*
 * Elimina un asset individual y sus transacciones asociadas
 * @deprecated Use portfolioOperations({ action: 'deleteAsset', payload: {...} })
 */
// exports.deleteAsset = assetOperations.deleteAsset;

/*
 * Elimina activos de una cuenta de portafolio (todos o por moneda)
 * @deprecated Use portfolioOperations({ action: 'deleteAssets', payload: {...} })
 */
// exports.deleteAssets = assetOperations.deleteAssets;

/*
 * Actualiza el sector de un stock en currentPrices (fallback manual)
 * @deprecated Use portfolioOperations({ action: 'updateStockSector', payload: {...} })
 */
// exports.updateStockSector = assetOperations.updateStockSector;

// ============================================================================
// Cloud Functions Callable - Operaciones de Settings (REF-005)
// ============================================================================
// DEPRECATED: Estas funciones fueron consolidadas en settingsOperations (SCALE-CF-001)
// TODO: Eliminar después de 2 semanas de uso exitoso (2025-01-07)

// DEPRECATED: Cloud Functions para currencies y userData
// Consolidadas en unified/settingsOperations.js (SCALE-CF-001)
// const settingsOperations = require('./services/settingsOperations');

/*
 * Agrega una nueva moneda al sistema
 * @see docs/stories/27.story.md (REF-005)
 * @deprecated Use settingsOperations({ action: 'addCurrency', payload: {...} })
 */
// exports.addCurrency = settingsOperations.addCurrency;

/*
 * Actualiza una moneda existente
 * @see docs/stories/27.story.md (REF-005)
 * @deprecated Use settingsOperations({ action: 'updateCurrency', payload: {...} })
 */
// exports.updateCurrency = settingsOperations.updateCurrency;

/*
 * Elimina una moneda del sistema
 * @see docs/stories/27.story.md (REF-005)
 * @deprecated Use settingsOperations({ action: 'deleteCurrency', payload: {...} })
 */
// exports.deleteCurrency = settingsOperations.deleteCurrency;

/*
 * Actualiza la moneda por defecto del usuario
 * @see docs/stories/27.story.md (REF-005)
 * @deprecated Use settingsOperations({ action: 'updateDefaultCurrency', payload: {...} })
 */
// exports.updateDefaultCurrency = settingsOperations.updateDefaultCurrency;

/*
 * Actualiza el país del usuario
 * @see docs/stories/27.story.md (REF-005)
 * @deprecated Use settingsOperations({ action: 'updateUserCountry', payload: {...} })
 */
// exports.updateUserCountry = settingsOperations.updateUserCountry;

/*
 * Actualiza el nombre para mostrar del usuario
 * @see docs/stories/27.story.md (REF-005)
 * @deprecated Use settingsOperations({ action: 'updateUserDisplayName', payload: {...} })
 */
// exports.updateUserDisplayName = settingsOperations.updateUserDisplayName;

// ============================================================================
// Cloud Functions Callable - Operaciones de Portfolio Accounts (REF-006)
// ============================================================================
// DEPRECATED: Estas funciones fueron consolidadas en accountOperations (SCALE-CF-001)
// TODO: Eliminar después de 2 semanas de uso exitoso (2025-01-07)

// DEPRECATED: Cloud Functions para portfolioAccounts
// Consolidadas en unified/accountOperations.js (SCALE-CF-001)
// const portfolioAccountOperations = require('./services/portfolioAccountOperations');

/*
 * Crea una nueva cuenta de portafolio
 * @see docs/stories/27.story.md (REF-006)
 * @deprecated Use accountOperations({ action: 'addPortfolioAccount', payload: {...} })
 */
// exports.addPortfolioAccount = portfolioAccountOperations.addPortfolioAccount;

/*
 * Actualiza una cuenta de portafolio existente
 * @see docs/stories/27.story.md (REF-006)
 * @deprecated Use accountOperations({ action: 'updatePortfolioAccount', payload: {...} })
 */
// exports.updatePortfolioAccount = portfolioAccountOperations.updatePortfolioAccount;

/*
 * Elimina una cuenta de portafolio
 * @see docs/stories/27.story.md (REF-006)
 * @deprecated Use accountOperations({ action: 'deletePortfolioAccount', payload: {...} })
 */
// exports.deletePortfolioAccount = portfolioAccountOperations.deletePortfolioAccount;

/*
 * Actualiza el balance de una moneda en una cuenta
 * @see docs/stories/27.story.md (REF-006)
 * @deprecated Use accountOperations({ action: 'updatePortfolioAccountBalance', payload: {...} })
 */
// exports.updatePortfolioAccountBalance = portfolioAccountOperations.updatePortfolioAccountBalance;

// ============================================================================
// Cloud Functions Callable - Optimización de Consultas (OPT-001)
// ============================================================================
// DEPRECATED: Estas funciones fueron consolidadas en queryOperations (SCALE-CF-001)
// TODO: Eliminar después de 2 semanas de uso exitoso (2025-01-07)

/*
 * Obtiene precios filtrados por símbolos que el usuario posee
 * Reduce lecturas de 56 (todos) a ~25 (solo del usuario)
 * @see docs/stories/6.story.md (OPT-001)
 * @deprecated Use queryOperations({ action: 'getCurrentPricesForUser', payload: {...} })
 */
// exports.getCurrentPricesForUser = userPricesService.getCurrentPricesForUser;

// ============================================================================
// Cloud Functions Callable - Pre-cálculo de Rendimientos (OPT-002)
// ============================================================================

/*
 * Pre-calcula rendimientos históricos en el servidor con cache
 * Reduce lecturas de ~200 a 1 (cache hit) por montaje del Dashboard
 * @see docs/stories/7.story.md (OPT-002)
 * @deprecated Use queryOperations({ action: 'getHistoricalReturns', payload: {...} })
 */
// exports.getHistoricalReturns = historicalReturnsService.getHistoricalReturns;

/*
 * FEAT-CHART-001: Pre-calcula rendimientos históricos de múltiples cuentas agregados
 * Permite visualizar rendimientos combinados de un subconjunto de cuentas
 * @see docs/stories/24.story.md (FEAT-CHART-001)
 * @deprecated Use queryOperations({ action: 'getMultiAccountHistoricalReturns', payload: {...} })
 */
// exports.getMultiAccountHistoricalReturns = historicalReturnsService.getMultiAccountHistoricalReturns;

// ============================================================================
// Cloud Functions - Pre-cálculo de Índices Históricos (OPT-009)
// ============================================================================
// NOTA: getIndexHistory está consolidada en queryOperations
// Pero refreshIndexCache es scheduled y se mantiene

/*
 * Obtiene datos históricos de índices de mercado con cache global
 * Reduce lecturas de ~1,300 a 1 (cache hit) por consulta
 * @see docs/stories/14.story.md (OPT-009)
 * @deprecated Use queryOperations({ action: 'getIndexHistory', payload: {...} })
 */
// exports.getIndexHistory = indexHistoryService.getIndexHistory;

/**
 * Refresca el cache de todos los índices históricos (scheduled)
 * Se ejecuta diariamente a las 00:30 UTC
 * NOTA: Esta función scheduled NO está consolidada, se mantiene activa
 * @see docs/stories/14.story.md (OPT-009)
 */
exports.refreshIndexCache = indexHistoryService.refreshIndexCache;

// ============================================================================
// Cloud Functions Callable - Distribución de Portafolio (SCALE-OPT-001)
// ============================================================================
// DEPRECATED: Estas funciones fueron consolidadas en queryOperations (SCALE-CF-001)
// TODO: Eliminar después de 2 semanas de uso exitoso (2025-01-07)

const { onCall, HttpsError } = require('firebase-functions/v2/https');
// DEPRECATED: portfolioDistributionService consolidado en unified/queryOperations
// const portfolioDistributionService = require('./services/portfolioDistributionService');
const { withRateLimit } = require('./utils/rateLimiter');

/*
 * Obtiene distribución del portafolio (sectores, países, holdings)
 * Migrado desde usePortfolioDistribution.ts y useCountriesDistribution.ts
 * Reduce lecturas Firestore de ~200 a 1 (cache hit)
 * 
 * @see docs/stories/55.story.md (SCALE-OPT-001)
 * @deprecated Use queryOperations({ action: 'getPortfolioDistribution', payload: {...} })
 */
/*
exports.getPortfolioDistribution = onCall(
  {
    cors: true,
    memory: '256MiB',
    timeoutSeconds: 60,
    minInstances: 0,
    maxInstances: 10,
  },
  withRateLimit({ functionName: 'getPortfolioDistribution', limit: 60, windowMs: 60000 })(
    async (request) => {
      console.log('[getPortfolioDistribution] Request received');
      
      if (!request.auth) {
        throw new HttpsError('unauthenticated', 'Autenticación requerida');
      }

      console.log('[getPortfolioDistribution] User:', request.auth.uid);
      const { accountIds, accountId, currency, includeHoldings } = request.data || {};
      console.log('[getPortfolioDistribution] Options:', { accountIds, accountId, currency, includeHoldings });

      try {
        const result = await portfolioDistributionService.getPortfolioDistribution(
          request.auth.uid,
          { 
            accountIds, 
            accountId, 
            currency: currency || 'USD', 
            includeHoldings: includeHoldings ?? true 
          }
        );

        console.log('[getPortfolioDistribution] Result:', {
          sectorsCount: result.sectors?.length || 0,
          holdingsCount: result.holdings?.length || 0,
          countriesCount: result.countries?.length || 0,
          fromCache: result.fromCache || false
        });

        return result;
      } catch (error) {
        console.error('[getPortfolioDistribution] Error:', error);
        throw new HttpsError('internal', 'Error calculando distribución del portafolio');
      }
    }
  )
);
*/

/*
 * Obtiene sectores disponibles en el sistema
 * @see docs/stories/55.story.md (SCALE-OPT-001)
 * @deprecated Use queryOperations({ action: 'getAvailableSectors', payload: {} })
 */
/*
exports.getAvailableSectors = onCall(
  {
    cors: true,
    memory: '256MiB',
    timeoutSeconds: 30,
    minInstances: 0,
    maxInstances: 5,
  },
  withRateLimit({ functionName: 'getAvailableSectors', limit: 30, windowMs: 60000 })(
    async (request) => {
      if (!request.auth) {
        throw new HttpsError('unauthenticated', 'Autenticación requerida');
      }

      try {
        const sectors = await portfolioDistributionService.getAvailableSectors();
        return { sectors };
      } catch (error) {
        console.error('[getAvailableSectors] Error:', error);
        throw new HttpsError('internal', 'Error obteniendo sectores disponibles');
      }
    }
  )
);
*/

// ============================================================================
// Rate Limiting Cleanup (SCALE-BE-004)
// ============================================================================

const admin = require('./services/firebaseAdmin');
const { RATE_LIMITS_COLLECTION } = require('./utils/rateLimiter');

/**
 * Limpia documentos de rate limits expirados de Firestore
 * Se ejecuta cada hora para evitar acumulación de documentos obsoletos
 * 
 * @see docs/stories/49.story.md (SCALE-BE-004)
 */
exports.cleanupRateLimits = onSchedule(
  {
    // OPT-FIRESTORE-002: Reducido de cada hora a cada 12h.
    // Con pocos usuarios activos, los rate limits apenas se acumulan.
    schedule: '0 */12 * * *',
    timeZone: 'America/New_York',
    retryCount: 1,
    memory: '256MiB',
  },
  async () => {
    const db = admin.firestore();
    const cutoff = Date.now() - (60 * 60 * 1000);
    
    const snapshot = await db.collection(RATE_LIMITS_COLLECTION)
      .where('lastUpdated', '<', cutoff)
      .limit(500)
      .get();
    
    if (snapshot.empty) {
      console.log('[cleanupRateLimits] No expired rate limit documents to clean');
      return;
    }
    
    const batch = db.batch();
    snapshot.docs.forEach(doc => batch.delete(doc.ref));
    await batch.commit();
    
    console.log(`[cleanupRateLimits] Cleaned ${snapshot.docs.length} expired rate limit docs`);
  }
);

// ============================================================================
// Health Check Endpoint - Circuit Breaker Status (SCALE-BE-003)
// ============================================================================

const { getAllCircuitStates, resetCircuit } = require('./utils/circuitBreaker');

/**
 * Health check endpoint that includes circuit breaker status
 * GET /healthCheck - Returns system health and circuit states
 * POST /healthCheck?reset=circuit-name - Resets a specific circuit
 * 
 * @see docs/stories/48.story.md (SCALE-BE-003)
 */
exports.healthCheck = onRequest({ cors: true }, async (req, res) => {
  const circuitStates = getAllCircuitStates();
  
  const openCircuits = Object.entries(circuitStates)
    .filter(([_, state]) => state.state === 'OPEN')
    .map(([name]) => name);

  const health = {
    status: openCircuits.length > 0 ? 'degraded' : 'healthy',
    timestamp: new Date().toISOString(),
    version: '2.0.0',
    circuits: circuitStates,
  };

  if (openCircuits.length > 0) {
    health.warnings = [`Circuit breakers open: ${openCircuits.join(', ')}`];
  }

  // Allow manual circuit reset via POST request
  if (req.method === 'POST' && req.query.reset) {
    const circuitName = req.query.reset;
    const wasReset = resetCircuit(circuitName);
    
    if (wasReset) {
      health.message = `Circuit '${circuitName}' was reset`;
    } else {
      health.message = `Circuit '${circuitName}' not found`;
    }
  }

  res.json(health);
});

// ============================================================================
// SCALE-CF-001: Funciones Unificadas (Cloud Functions Consolidation)
// ============================================================================

/**
 * Router unificado para operaciones de assets
 * Consolida 8 funciones: createAsset, updateAsset, sellAsset, deleteAsset,
 * deleteAssets, sellPartialAssetsFIFO, addCashTransaction, updateStockSector
 * 
 * @see docs/stories/56.story.md (SCALE-CF-001)
 */
const { portfolioOperations } = require('./services/unified/portfolioOperations');
exports.portfolioOperations = portfolioOperations;

/**
 * Router unificado para operaciones de settings
 * Consolida 6 funciones: addCurrency, updateCurrency, deleteCurrency,
 * updateDefaultCurrency, updateUserCountry, updateUserDisplayName
 * 
 * @see docs/stories/56.story.md (SCALE-CF-001)
 */
const { settingsOperations: unifiedSettingsOps } = require('./services/unified/settingsOperations');
exports.settingsOperations = unifiedSettingsOps;

/**
 * Router unificado para operaciones de cuentas
 * Consolida 4 funciones: addPortfolioAccount, updatePortfolioAccount,
 * deletePortfolioAccount, updatePortfolioAccountBalance
 * 
 * @see docs/stories/56.story.md (SCALE-CF-001)
 */
const { accountOperations } = require('./services/unified/accountOperations');
exports.accountOperations = accountOperations;

/**
 * Router unificado para operaciones de consulta
 * Consolida 6 funciones: getCurrentPricesForUser, getHistoricalReturns,
 * getMultiAccountHistoricalReturns, getIndexHistory, getPortfolioDistribution, getAvailableSectors
 * 
 * NOTA: Usa 512MiB de memoria para soportar cálculos pesados
 * 
 * @see docs/stories/56.story.md (SCALE-CF-001)
 */
const { queryOperations } = require('./services/unified/queryOperations');
exports.queryOperations = queryOperations;

/**
 * HU 5.2: El Copilot trabaja en segundo plano.
 *
 * - copilotOperations: lanzar un analisis y consultar su estado (onCall).
 * - copilotAnalysisWorker: corre las tres etapas cuando el usuario ya se fue.
 * - scheduledCopilotWatchdog: 15 minutos sin avanzar de etapa es un fallo
 *   (RN-5.2-Q), y el aviso en la campana no lo puede crear el navegador.
 *
 * El navegador ya no llama a la Lambda del Copilot: por eso desaparece el 502
 * que la capa de entrada devolvia desde mayo de 2026.
 *
 * @see platform-docs/stories/5.2-copilot-segundo-plano-progreso/refinamiento.md
 */
const { copilotOperations } = require('./services/unified/copilotOperations');
const { copilotAnalysisWorker } = require('./services/copilot/copilotWorker');
const { scheduledCopilotWatchdog } = require('./services/copilot/copilotWatchdog');

exports.copilotOperations = copilotOperations;
exports.copilotAnalysisWorker = copilotAnalysisWorker;
exports.scheduledCopilotWatchdog = scheduledCopilotWatchdog;

/**
 * HU 8.1: Conecto mi cuenta de Interactive Brokers a una cuenta de mi portafolio.
 *
 * - ibkrOperations: validar el token Flex contra IBKR, guardar la conexión con
 *   el token cifrado (Cloud KMS), editar asignaciones y desconectar (onCall).
 *
 * No lee ni registra operaciones: eso llega con la HU 8.2.
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md
 */
const { ibkrOperations } = require('./services/unified/ibkrOperations');
exports.ibkrOperations = ibkrOperations;

/**
 * HU 8.2.1: Leo y veo mi último año de operaciones de Interactive Brokers.
 *
 * - ibkrOperations (acciones startRead, listReadTrades): poner en cola una
 *   lectura y ver lo leído.
 * - ibkrReadWorker: corre la lectura aunque el usuario cierre la página
 *   (onDocumentWritten sobre ibkrReads/{connectionId}).
 *
 * No registra ninguna transacción ni toca saldos.
 *
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md
 */
const { ibkrReadWorker } = require('./services/ibkr/ibkrReadWorker');
exports.ibkrReadWorker = ibkrReadWorker;

/**
 * HU 6.9.1: Las posiciones cerradas solo se recalculan si algo cambió.
 *
 * - transactionVersionOnWrite: sube `transactionVersions/{userId}.version` con
 *   cada compra o venta que se crea, edita o borra, venga de donde venga. El
 *   navegador reutiliza su copia de las transacciones mientras esa marca no
 *   cambie (RN-6.9-J, RN-6.9.1-J, RN-6.9.1-K).
 *
 * @see platform-docs/stories/6.9.1-posiciones-cerradas-sin-recalculo/refinamiento.md
 */
const { transactionVersionOnWrite } = require('./services/closedPositions/transactionVersionTrigger');

exports.transactionVersionOnWrite = transactionVersionOnWrite;

/**
 * COST-OPT-002: Scheduled Functions para consolidación de períodos
 * 
 * - consolidateMonthlyPerformance: Día 1 de cada mes, 00:30 ET
 * - consolidateYearlyPerformance: 1 de Enero, 01:00 ET
 * 
 * @see docs/stories/63.story.md (COST-OPT-002)
 */
const { 
  consolidateMonthlyPerformance, 
  consolidateYearlyPerformance 
} = require('./services/periodConsolidationScheduled');

exports.consolidateMonthlyPerformance = consolidateMonthlyPerformance;
exports.consolidateYearlyPerformance = consolidateYearlyPerformance;

// ============================================================================
// RBAC-001: Auth Triggers para Sistema de Roles
// ============================================================================

/**
 * NOTA: beforeUserCreated (Blocking Functions) requiere Google Cloud Identity 
 * Platform (GCIP) habilitado, no disponible en Firebase Auth estándar.
 * 
 * Alternativa implementada:
 * - Admin: Claims configurados manualmente via scripts/set-admin-claims.js
 * - Usuarios: Sin claims = tratados como 'user' por defecto en authorization.js
 * 
 * @see docs/architecture/role-based-access-control-design.md
 */
// exports.onUserCreate = onUserCreate;

// ============================================================================
// OPT-DEMAND-101: Market Data Token Service
// ============================================================================

/**
 * Genera tokens temporales HMAC-SHA256 para acceder al API Lambda finance-query.
 * El frontend usa estos tokens para llamadas directas (sin proxy Cloud Function).
 * 
 * Flujo:
 * 1. Frontend llama a getMarketDataToken() (autenticado con Firebase)
 * 2. Cloud Function genera token firmado con secret compartido
 * 3. Frontend usa token para llamar API Lambda directamente
 * 4. Token expira en 5 minutos, frontend renueva automáticamente
 * 
 * @see docs/stories/71.story.md (OPT-DEMAND-101)
 * @see docs/architecture/on-demand-pricing-architecture.md
 */
const { getMarketDataToken } = require('./services/marketDataTokenService');
exports.getMarketDataToken = getMarketDataToken;

// ============================================================================
// OPT-DEMAND-CLEANUP: Funciones EOD Consolidadas
// ============================================================================
// NOTA: Las funciones dailyEODSnapshot y scheduledPortfolioCalculations fueron
// eliminadas (2026-01-17). La funcionalidad está consolidada en:
// - unifiedMarketDataUpdate: Ejecuta 1x/día a las 17:05 ET
// - queryOperations: Para cálculos on-demand
//
// @see docs/architecture/OPT-DEMAND-CLEANUP-firestore-fallback-removal.md

// ============================================================================
// FEAT-IMPORT: Transaction Import Module (IMPORT-001, IMPORT-002)
// ============================================================================

/**
 * Cloud Function: analyzeTransactionFile
 * 
 * Analyzes uploaded transaction files (Excel/CSV) and returns automatic
 * column mappings with confidence levels. Supports known broker formats
 * (Interactive Brokers, TD Ameritrade, Fidelity, eToro) and generic detection.
 * 
 * @see docs/stories/89.story.md (IMPORT-001)
 * @see docs/architecture/FEAT-IMPORT-001-smart-transaction-import-design.md
 */
const {
  analyzeTransactionFile,
  importTransactionBatch,
  saveImportMemory,
  classifyTransactionRows,
} = require('./services/transactions');
exports.analyzeTransactionFile = analyzeTransactionFile;

/**
 * Cloud Function: importTransactionBatch
 * 
 * Imports a batch of validated transactions to Firestore. Creates assets
 * if they don't exist, enriches with market data, detects duplicates,
 * and updates asset balances atomically.
 * 
 * @see docs/stories/90.story.md (IMPORT-002)
 * @see docs/architecture/FEAT-IMPORT-001-smart-transaction-import-design.md
 */
exports.importTransactionBatch = importTransactionBatch;

/**
 * Cloud Function: saveImportMemory
 *
 * HU 1.1: Persiste la memoria interna del canal de importación (mapeo de columnas
 * confirmado por formato de origen) después de una importación confirmada.
 * Único punto de escritura de esa memoria.
 *
 * @see platform-docs/stories/1.1-perfil-importacion-recordado/
 */
exports.saveImportMemory = saveImportMemory;

/**
 * Cloud Function: classifyTransactionRows
 *
 * HU 1.3: clasifica las filas de una reimportacion en nuevas / ya registradas
 * ANTES de confirmar, para que el usuario decida que se importa. Solo lectura.
 *
 * @see platform-docs/stories/1.3-reimportacion-clasificada/
 */
exports.classifyTransactionRows = classifyTransactionRows;

// ============================================================================
// GATE-001: Mock Subscription Provider (Feature Gating)
// ============================================================================

/**
 * Cloud Function Callable para cambiar plan de suscripción en desarrollo.
 * Protegida por variable PAYMENT_MOCK_ENABLED — NO habilitar en producción.
 *
 * @see docs/architecture/FEAT-GATE-001-feature-gating-subscription-plans-design.md
 */
const { mockSetSubscription } = require("./services/payment/mockSubscriptionService");
exports.mockSetSubscription = mockSetSubscription;

// GATE-008: Cancel/Downgrade Subscription
const { cancelSubscription } = require("./services/payment/cancelSubscriptionService");
exports.cancelSubscription = cancelSubscription;

// PAY-REACT-001: Reactivate Subscription (undo pending cancellation)
const { reactivateSubscription } = require("./services/payment/reactivateSubscriptionService");
exports.reactivateSubscription = reactivateSubscription;

// ============================================================================
// WHOP: Payment & Subscription Management
// WHOP-005: Whop secrets wired via string references in CF options
// ============================================================================
const subscriptionService = require("./services/payment/subscriptionService");
const { handleWebhook } = require("./services/payment/webhookHandler");
const { TRIAL_CONFIG } = require("./services/payment/planFeatures");

const PLAN_RANKS = { free: 0, trial: 0, pro: 1, lifetime: 2 };

exports.createCheckoutSession = onCall(
  { cors: true, memory: "256MiB", timeoutSeconds: 30, minInstances: 0,
    secrets: ["WHOP_API_KEY", "WHOP_WEBHOOK_SECRET", "WHOP_COMPANY_ID"] },
  withRateLimit('createCheckoutSession')(async (request) => {
    if (!request.auth) {
      throw new HttpsError("unauthenticated", "Autenticación requerida");
    }
    const { planId, interval, trial } = request.data || {};
    if (!["pro", "lifetime"].includes(planId)) {
      throw new HttpsError("invalid-argument", "Plan no válido. Usa: pro o lifetime");
    }
    if (planId === "pro" && !["month", "year"].includes(interval)) {
      throw new HttpsError("invalid-argument", "Intervalo no válido para Pro. Usa: month o year");
    }

    const userDoc = await admin.firestore().collection("userData").doc(request.auth.uid).get();
    const subscription = userDoc.data()?.subscription || {};
    const currentPlan = subscription.planId || "free";
    const currentRank = PLAN_RANKS[currentPlan] ?? 0;
    const targetRank = PLAN_RANKS[planId] ?? 0;

    // WHOP-010: Trial validation
    let trialDays = 0;
    if (trial === true) {
      if (planId !== "pro" || interval !== "month") {
        throw new HttpsError("failed-precondition", "El trial solo está disponible para el Plan PRO mensual");
      }
      if (currentPlan !== "free") {
        throw new HttpsError("failed-precondition", "El trial solo está disponible para usuarios Free");
      }
      if (subscription.hasUsedTrial) {
        throw new HttpsError("failed-precondition", "Ya utilizaste tu periodo de prueba gratuito");
      }
      trialDays = TRIAL_CONFIG.PERIOD_DAYS;
    }

    // WHOP-010: Allow trial→paid conversion (same rank but different origin)
    const isTrialConversion = currentPlan === planId && subscription.subscriptionOrigin === "trial";

    // WHOP-005 AC-13: PLAN_RANK guard — reject downgrade or same-plan checkout
    if (currentRank >= targetRank && !isTrialConversion) {
      throw new HttpsError("failed-precondition", "No puedes hacer downgrade ni renovar el mismo plan desde checkout");
    }

    return await subscriptionService.initiateCheckout(
      request.auth.uid, request.auth.token.email, planId, interval || "lifetime", { trialDays }
    );
  })
);

exports.createPortalSession = onCall(
  { cors: true, memory: "256MiB", timeoutSeconds: 30, minInstances: 0,
    secrets: ["WHOP_API_KEY", "WHOP_WEBHOOK_SECRET", "WHOP_COMPANY_ID"] },
  withRateLimit('createPortalSession')(async (request) => {
    if (!request.auth) {
      throw new HttpsError("unauthenticated", "Autenticación requerida");
    }
    return await subscriptionService.createPortalSession(request.auth.uid);
  })
);

exports.handlePaymentWebhook = onRequest(
  { cors: false, memory: "256MiB", timeoutSeconds: 60, minInstances: 0,
    secrets: ["AWS_SES_ACCESS_KEY_ID", "AWS_SES_SECRET_ACCESS_KEY", "WHOP_API_KEY", "WHOP_WEBHOOK_SECRET", "WHOP_COMPANY_ID"] },
  handleWebhook
);

// PAY-005: Reconciliación automática de suscripciones vencidas
const { reconcileSubscriptions } = require("./services/payment/reconcileSubscriptions");
exports.reconcileSubscriptions = reconcileSubscriptions;

// PAY-BILLING-001: Invoice History
const { getSubscriptionInvoices } = require("./services/payment/invoiceService");
exports.getSubscriptionInvoices = getSubscriptionInvoices;

// PAY-PAYMENT-001: Payment Method Info
const { getPaymentMethod } = require("./services/payment/paymentMethodService");
exports.getPaymentMethod = getPaymentMethod;

// Resumen de solo lectura para la app personal de finanzas del dueño. La clave está en FINANZAS_ACCESO.
const resumenParaFinanzas = require('./services/resumenParaFinanzas');
const finanzasAcceso = defineSecret('FINANZAS_ACCESO');
exports.resumenParaFinanzas = onRequest(
  { region: 'us-central1', maxInstances: 1, secrets: [finanzasAcceso], cors: false },
  (pedido, respuesta) =>
    resumenParaFinanzas.atender(pedido, respuesta, {
      db: admin.firestore(),
      acceso: finanzasAcceso.value(),
      avisar: console.warn,
    }),
);
