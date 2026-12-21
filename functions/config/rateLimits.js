/**
 * Rate Limits Configuration for all 22 Callable Cloud Functions
 * 
 * Limits per minute by criticality:
 * - 🔴 Costosas (15/min): Cálculos pesados, múltiples queries
 * - 🟡 Normales (30-50/min): Operaciones típicas de usuario
 * - 🟢 Infrecuentes (5-10/min): Settings, configuración
 * 
 * @see SCALE-BE-004 - Rate Limiting Implementation
 */

const RATE_LIMITS = {
  // ═══════════════════════════════════════════════════════════════
  // 🔴 Funciones Costosas - Cálculos Pesados
  // ═══════════════════════════════════════════════════════════════
  getHistoricalReturns: { limit: 15, windowMs: 60000 },
  getMultiAccountHistoricalReturns: { limit: 15, windowMs: 60000 },

  // ═══════════════════════════════════════════════════════════════
  // 🔴 Operaciones de Escritura Críticas
  // ═══════════════════════════════════════════════════════════════
  createAsset: { limit: 30, windowMs: 60000 },
  sellAsset: { limit: 30, windowMs: 60000 },
  sellPartialAssetsFIFO: { limit: 30, windowMs: 60000 },
  addCashTransaction: { limit: 30, windowMs: 60000 },
  // HU 2.2: la conversión afecta dos saldos en una escritura
  convertAccountCurrency: { limit: 30, windowMs: 60000 },
  // HU 2.3: confirmacion unica de la base de costo de un saldo
  confirmBalanceCostBasis: { limit: 30, windowMs: 60000 },
  // HU 2.4: recalculo del historico. Limite bajo a proposito: se dispara una vez
  // por usuario y cada pasada barre sus ventas y consulta tasas historicas
  backfillRealizedFxDecomposition: { limit: 10, windowMs: 60000 },
  // HU 2.6: el ajuste manual de un saldo deja su asiento
  registerBalanceAdjustment: { limit: 30, windowMs: 60000 },
  // HU 2.6: migracion del libro mayor. Limite bajo a proposito: se dispara una
  // vez por usuario y cada pasada barre sus cuentas consultando tasas historicas
  migrateBalanceLedger: { limit: 10, windowMs: 60000 },
  // HU 2.7: corregir el saldo inicial reescribe la apertura y replaya el saldo
  correctOpeningBalance: { limit: 30, windowMs: 60000 },
  // HU 5.2: lanzar un analisis abre un documento y vuelve, pero dispara trabajo
  // en segundo plano y consume cuota del motor de IA. Limite bajo a proposito
  startAnalysis: { limit: 10, windowMs: 60000 },
  getAnalysisState: { limit: 30, windowMs: 60000 },
  // HU 8.1: conexión con IBKR. Son acciones infrecuentes; el límite que de
  // verdad protege a IBKR es el presupuesto por token (ibkrRequestBudget)
  ibkrValidateConnection: { limit: 10, windowMs: 60000 },
  ibkrSaveConnection: { limit: 10, windowMs: 60000 },
  ibkrUpdateAssignments: { limit: 10, windowMs: 60000 },
  ibkrDisconnect: { limit: 10, windowMs: 60000 },
  // HU 8.2.1: una lectura a la vez por conexión ya la frena el servidor
  // (RN-8.2.1-B); ver lo leído pasa páginas, así que admite más.
  ibkrStartRead: { limit: 10, windowMs: 60000 },
  ibkrListReadTrades: { limit: 60, windowMs: 60000 },
  // HU 8.3.1: la Bandeja de operaciones. Ver la bandeja es como ver lo leído;
  // descartar y deshacer son clics de una persona.
  ibkrListInbox: { limit: 60, windowMs: 60000 },
  ibkrDiscardTrade: { limit: 30, windowMs: 60000 },
  ibkrUndoDecision: { limit: 30, windowMs: 60000 },
  // HU 8.3.2: indicar la comisión también es un clic de una persona (DT-7).
  ibkrIndicateCommission: { limit: 30, windowMs: 60000 },
  // HU 8.3.3: aplicar una anulación, igual (DT-7).
  ibkrApplyAnnulment: { limit: 30, windowMs: 60000 },

  // ═══════════════════════════════════════════════════════════════
  // 🟡 Operaciones de Lectura
  // ═══════════════════════════════════════════════════════════════
  getCurrentPricesForUser: { limit: 30, windowMs: 60000 },
  getIndexHistory: { limit: 30, windowMs: 60000 },
  // HU 2.1: el diálogo de efectivo la consulta al abrirse y al cambiar la fecha
  getHistoricalExchangeRate: { limit: 30, windowMs: 60000 },
  // HU 2.3: estimacion de la base de un saldo sin historia conocida
  getBalanceCostBasisEstimate: { limit: 30, windowMs: 60000 },
  // HU 2.6: el historial de un saldo se pide al desplegar su tarjeta
  getBalanceLedger: { limit: 30, windowMs: 60000 },
  // HU 2.7: el plan de la correccion se pide al abrir el dialogo de correccion
  getOpeningCorrectionPlan: { limit: 30, windowMs: 60000 },
  // HU 6.8.1: el aviso de corrección del historial se pide al abrir el
  // Dashboard o Inteligencia
  getHistoryCorrectionStatus: { limit: 30, windowMs: 60000 },
  // HU 6.11.5: la cabecera del día anterior se pide al abrir /portfolio o
  // cambiar de moneda, y solo si el navegador no la tiene guardada
  getPreviousDayPerformance: { limit: 30, windowMs: 60000 },
  // HU 6.15: el resto de la lista de posiciones se pide una vez por selección
  // de cuentas, al usar la tabla (y al pulsar Reintentar)
  getPortfolioDistributionHoldings: { limit: 30, windowMs: 60000 },

  // ═══════════════════════════════════════════════════════════════
  // 🟡 Operaciones de Escritura Normales
  // ═══════════════════════════════════════════════════════════════
  updateAsset: { limit: 50, windowMs: 60000 },
  deleteAsset: { limit: 20, windowMs: 60000 },
  deleteAssets: { limit: 10, windowMs: 60000 },
  updateStockSector: { limit: 20, windowMs: 60000 },

  // ═══════════════════════════════════════════════════════════════
  // 🟢 Settings - Operaciones Infrecuentes
  // ═══════════════════════════════════════════════════════════════
  addCurrency: { limit: 10, windowMs: 60000 },
  updateCurrency: { limit: 10, windowMs: 60000 },
  deleteCurrency: { limit: 10, windowMs: 60000 },
  updateDefaultCurrency: { limit: 10, windowMs: 60000 },
  updateUserCountry: { limit: 5, windowMs: 60000 },
  updateUserDisplayName: { limit: 5, windowMs: 60000 },

  // ═══════════════════════════════════════════════════════════════
  // 🟡 On-Demand Performance (OPT-DEMAND-102)
  // ═══════════════════════════════════════════════════════════════
  getPerformanceOnDemand: { limit: 20, windowMs: 60000 },

  // ═══════════════════════════════════════════════════════════════
  // 🟢 Portfolio Accounts
  // ═══════════════════════════════════════════════════════════════
  addPortfolioAccount: { limit: 10, windowMs: 60000 },
  updatePortfolioAccount: { limit: 20, windowMs: 60000 },
  deletePortfolioAccount: { limit: 5, windowMs: 60000 },
  updatePortfolioAccountBalance: { limit: 30, windowMs: 60000 },

  // ═══════════════════════════════════════════════════════════════
  // 💳 Payment Functions (PAY-005 F5-02)
  // ═══════════════════════════════════════════════════════════════
  createCheckoutSession: { limit: 3, windowMs: 60000 },
  createPortalSession: { limit: 5, windowMs: 60000 },
};

const DEFAULT_LIMIT = { limit: 30, windowMs: 60000 };

function getRateLimitConfig(functionName) {
  return RATE_LIMITS[functionName] || DEFAULT_LIMIT;
}

function getAllRateLimits() {
  return { ...RATE_LIMITS };
}

module.exports = { 
  RATE_LIMITS, 
  DEFAULT_LIMIT,
  getRateLimitConfig,
  getAllRateLimits,
};
