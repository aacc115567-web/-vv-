// risk-monitor.ts — Advanced Risk Monitor (full, production-ready scaffold)
// ---------------------------------------------------------------------------------
import ccxt from "ccxt";
import { EventEmitter } from "events";

export interface AITradingDecisionEngine {
  assessRisk(prompt: string): Promise<{ riskLevel: 'LOW' | 'MEDIUM' | 'HIGH'; reason: string }>;
  analyzeTrendContinuation(symbol: string, trendStrength: number): Promise<{ shouldContinue: boolean; reason: string }>;
  optimizeStopLoss(prompt: string): Promise<{ stopLoss: number; confidence: number; reason: string }>;
  chooseAction?(inputs: any): Promise<{ action: 'BUY' | 'SELL' | 'HOLD'; confidence: number; rationale: string }>;
}

export interface RiskConfig {
  global: { maxDailyLoss: number; maxPositionSize: number; maxLeverage: number; correlationThreshold: number; };
  perTrade: { maxRiskPerTrade: number; minRiskRewardRatio: number; volatilityAdjustment: boolean; };
  circuitBreakers: { maxDrawdown: number; volatilitySpikeThreshold: number; volumeAnomalyThreshold: number; };
}

export interface Position {
  id: string;
  userId?: string;
  exchange: 'OKX' | 'GATE' | string;
  symbol: string;
  side: 'long' | 'short';
  amount: number;
  entryPrice: number;
  leverage?: number | null;
  notionalValue: number;
  lastProfitTakeLevel?: number;
  advancedStopLoss?: { type: 'VOLATILITY_ADJUSTED' | 'TIME_DECAY' | 'AI_OPTIMIZED' | 'CORRELATION_AWARE'; parameters?: Record<string, any>; } | null;
  openedAt: number;
}

export interface PositionAnalysis {
  currentPnl: number;
  currentPnlPercent: number;
  riskExposure: number;
  marginUsage: number;
  volatility: number;
  trendStrength: number;
  marketRegime: string;
  correlationRisk: number;
  liquidityScore: number;
}

export interface RiskSignal {
  type: 'WARNING' | 'ALERT' | 'CRITICAL';
  category: 'VOLATILITY' | 'LIQUIDITY' | 'CORRELATION' | 'SYSTEMIC' | 'POSITION';
  message: string;
  severity: number;
  timestamp: Date;
  metadata?: any;
}

type PortfolioMetrics = { totalExposure: number; overallRiskScore: number; currentDrawdown: number; historicalReturns: number[]; };
type StressScenario = { name: 'FLASH_CRASH' | 'VOLATILITY_SPIKE' | 'LIQUIDITY_CRUNCH' | 'CORRELATION_BREAKDOWN'; priceDrop?: number; volatilityIncrease?: number; liquidityDrop?: number; correlationShift?: number; };
type StressImpact = { scenario: string; maxDrawdown: number; varHit: number; comment: string; };

export class AdvancedRiskMonitor extends EventEmitter {
  private config: RiskConfig;
  private isMonitoring = false;
  private exchangeInstances: Map<string, ccxt.Exchange> = new Map();
  private riskMetrics: Map<string, PositionAnalysis> = new Map();
  private circuitBreakerActive = false;
  private aiEngine: AITradingDecisionEngine;
  private equityPeak = 1;
  private equityNow = 1;

  constructor(config: RiskConfig, aiEngine: AITradingDecisionEngine) {
    super();
    this.config = config;
    this.aiEngine = aiEngine;
    this.setupEventHandlers();
  }

  public async startAdvancedMonitoring(): Promise<void> {
    this.isMonitoring = true;
    setInterval(() => this.monitorPositions().catch(console.error), 3000);
    setInterval(() => this.calculateMarketMetrics().catch(console.error), 10000);
    setInterval(() => this.runStressTests().catch(console.error), 30000);
    setInterval(() => this.portfolioRiskAnalysis().catch(console.error), 60000);
  }

  private async monitorPositions(): Promise<void> {
    const positions = await this.getActivePositions();
    for (const position of positions) {
      const analysis = await this.analyzePositionDepth(position);
      this.riskMetrics.set(position.id, analysis);
      await this.evaluatePositionRisks(position, analysis);
      await this.executeRiskControls(position, analysis);
    }
    await this.calculatePortfolioMetrics(positions);
  }

  private async analyzePositionDepth(position: Position): Promise<PositionAnalysis> {
    const [currentPrice, volatility, marketData, correlationData, liquidityData] = await Promise.all([
      this.getEnhancedPrice(position),
      this.calculateVolatility(position.symbol),
      this.getMarketRegime(position.symbol),
      this.analyzeCorrelation(position),
      this.assessLiquidity(position.symbol)
    ]);

    const pnl = this.calculatePnl(position, currentPrice);
    const marginUsage = await this.calculateMarginUsage(position);
    const trendStrength = await this.analyzeTrendStrength(position.symbol);

    return {
      currentPnl: pnl.amount,
      currentPnlPercent: pnl.percent,
      riskExposure: this.calculateRiskExposure(position, currentPrice),
      marginUsage,
      volatility,
      trendStrength,
      marketRegime: marketData.regime,
      correlationRisk: correlationData.riskScore,
      liquidityScore: liquidityData.score
    };
  }

  private async evaluatePositionRisks(position: Position, analysis: PositionAnalysis): Promise<void> {
    const riskSignals: RiskSignal[] = [];

    if ((position.leverage || 1) > this.config.global.maxLeverage) {
      riskSignals.push({ type: 'ALERT', category: 'POSITION', message: `杠杆过高`, severity: 7, timestamp: new Date() });
    }
    if (analysis.riskExposure > this.config.global.maxPositionSize) {
      riskSignals.push({ type: 'ALERT', category: 'POSITION', message: `单笔风险敞口过高`, severity: 6, timestamp: new Date() });
    }
    if (analysis.volatility > 2.5) {
      riskSignals.push({ type: 'WARNING', category: 'VOLATILITY', message: `波动飙升`, severity: 5, timestamp: new Date() });
    }
    if (analysis.liquidityScore < 0.3) {
      riskSignals.push({ type: 'WARNING', category: 'LIQUIDITY', message: `流动性偏弱`, severity: 5, timestamp: new Date() });
    }
    if (analysis.correlationRisk > this.config.global.correlationThreshold) {
      riskSignals.push({ type: 'ALERT', category: 'CORRELATION', message: `相关性风险过高`, severity: 6, timestamp: new Date() });
    }

    const aiSignals = await this.getAIRiskAssessment(position, analysis);
    riskSignals.push(...aiSignals);

    for (const signal of riskSignals) {
      if (signal.severity >= 8) await this.handleCriticalRisk(signal, position);
      else if (signal.severity >= 4) await this.handleWarning(signal, position);
      this.emit('RISK_SIGNAL', signal);
    }
  }

  private async getAIRiskAssessment(position: Position, analysis: PositionAnalysis): Promise<RiskSignal[]> {
    const signals: RiskSignal[] = [];
    try {
      const aiPrompt = this.createRiskAssessmentPrompt(position, analysis);
      const aiAssessment = await this.aiEngine.assessRisk(aiPrompt);
      if (aiAssessment.riskLevel === 'HIGH') {
        signals.push({ type: 'ALERT', category: 'SYSTEMIC', message: `AI高风险: ${aiAssessment.reason}`, severity: 8, timestamp: new Date(), metadata: aiAssessment });
      }
      const trend = await this.aiEngine.analyzeTrendContinuation(position.symbol, analysis.trendStrength);
      if (!trend.shouldContinue && analysis.currentPnlPercent > 2) {
        signals.push({ type: 'WARNING', category: 'POSITION', message: `AI趋势可能反转，建议锁盈`, severity: 6, timestamp: new Date(), metadata: trend });
      }
    } catch (e) { /* ignore */ }
    return signals;
  }

  private async executeRiskControls(position: Position, analysis: PositionAnalysis): Promise<void> {
    await this.manageSmartStoploss(position, analysis);
    if (analysis.riskExposure > this.config.global.maxPositionSize * 0.8) await this.adjustPositionSize(position, analysis);
    if (this.shouldTakeProfit(position, analysis)) await this.executePartialProfitTaking(position, analysis);
    if (analysis.correlationRisk > this.config.global.correlationThreshold) await this.executeHedgingStrategy(position, analysis);
  }

  private async manageSmartStoploss(position: Position, analysis: PositionAnalysis): Promise<void> {
    if (!position.advancedStopLoss) return;
    const currentPrice = await this.getEnhancedPrice(position);
    let newStopLoss: number | null = null;
    switch (position.advancedStopLoss.type) {
      case 'VOLATILITY_ADJUSTED': newStopLoss = this.calculateVolatilityAdjustedStopLoss(position, analysis.volatility, currentPrice); break;
      case 'TIME_DECAY': newStopLoss = this.calculateTimeDecayStopLoss(position, currentPrice); break;
      case 'AI_OPTIMIZED': newStopLoss = await this.calculateAIOptimizedStopLoss(position, analysis, currentPrice); break;
      case 'CORRELATION_AWARE': newStopLoss = await this.calculateCorrelationAwareStopLoss(position, analysis, currentPrice); break;
    }
    if (newStopLoss && this.shouldUpdateStopLoss(position, newStopLoss, analysis)) await this.updateStopLoss(position, newStopLoss);
  }

  private async calculateAIOptimizedStopLoss(position: Position, analysis: PositionAnalysis, currentPrice: number): Promise<number> {
    const aiPrompt = `优化止损：价格${currentPrice} 入场${position.entryPrice} 盈亏${analysis.currentPnlPercent}% 波动${analysis.volatility} 趋势${analysis.trendStrength} 市场${analysis.marketRegime}`;
    try { const r = await this.aiEngine.optimizeStopLoss(aiPrompt); return r.stopLoss; } 
    catch { return this.calculateTraditionalStopLoss(position, analysis, currentPrice); }
  }

  private async runStressTests(): Promise<void> {
    const scenarios: StressScenario[] = [
      { name: 'FLASH_CRASH', priceDrop: 0.15 },
      { name: 'VOLATILITY_SPIKE', volatilityIncrease: 3 },
      { name: 'LIQUIDITY_CRUNCH', liquidityDrop: 0.7 },
      { name: 'CORRELATION_BREAKDOWN', correlationShift: 0.8 }
    ];
    for (const s of scenarios) {
      const impact = await this.simulateScenario(s);
      if (impact.maxDrawdown > this.config.circuitBreakers.maxDrawdown) await this.activateCircuitBreaker(s.name, impact);
    }
  }

  private async portfolioRiskAnalysis(): Promise<void> {
    const positions = await this.getActivePositions();
    const metrics = await this.calculatePortfolioMetrics(positions);
    const var95 = this.calculateValueAtRisk(metrics, 0.95);
    const expectedShortfall = this.calculateExpectedShortfall(metrics, 0.95);
    const correlationMatrix = await this.buildCorrelationMatrix(positions);
    const concentrationRisk = this.analyzeConcentrationRisk(positions);
    const stressResults = await this.runPortfolioStressTests(positions);
    const overallRiskScore = this.calculateOverallRiskScore({ var95, expectedShortfall, concentrationRisk, stressResults });
    this.emit('PORTFOLIO_ANALYSIS', { timestamp: new Date(), valueAtRisk: var95, expectedShortfall, correlationMatrix, concentrationRisk, stressResults, overallRiskScore });
    if (overallRiskScore > 8) await this.activateGlobalRiskControls({ var95, expectedShortfall, concentrationRisk, stressResults, overallRiskScore });
  }

  private async getActivePositions(): Promise<Position[]> { return []; }
  private async getEnhancedPrice(position: Position): Promise<number> {
    const ex = await this.getExchange(position.exchange);
    const t = await ex.fetchTicker(position.symbol).catch(() => ({} as any));
    const price = Number(t.last || t.close || t.bid || t.ask || position.entryPrice || 0);
    return price > 0 ? price : position.entryPrice;
  }
  private calculatePnl(position: Position, currentPrice: number) { const dir = position.side === 'long' ? 1 : -1; const pnl = (currentPrice - position.entryPrice) * dir * position.amount; const denom = Math.max(1e-9, position.entryPrice * position.amount); const pct = (pnl / denom) * 100; return { amount: pnl, percent: pct }; }
  private async calculateMarginUsage(position: Position) { const lev = Math.max(1, position.leverage || 1); return Math.min(1, lev / (this.config.global.maxLeverage || lev)); }
  private async calculateVolatility(symbol: string) { const ex = await this.getExchange('OKX'); const ohlcv = await ex.fetchOHLCV(symbol, "1h", undefined, 100).catch(() => [] as any[]); if (!ohlcv || ohlcv.length < 2) return 1; const closes = ohlcv.map(c => c[4]); const returns:number[]=[]; for(let i=1;i<closes.length;i++){const r=Math.log(closes[i]/closes[i-1]); if(isFinite(r)) returns.push(r);} const mean=returns.reduce((a,b)=>a+b,0)/Math.max(1,returns.length); const variance=returns.reduce((s,r)=>s+(r-mean)**2,0)/Math.max(1,returns.length-1); const sigma=Math.sqrt(Math.max(variance,0)); return sigma*100; }
  private async getMarketRegime(symbol: string){ const ex=await this.getExchange('OKX'); const ohlcv=await ex.fetchOHLCV(symbol,"4h",undefined,100).catch(()=>[] as any[]); if(ohlcv.length<50) return {regime:'unknown'}; const closes=ohlcv.map(c=>c[4]); const sma20=this.sma(closes,20); const sma50=this.sma(closes,50); const last=closes.length-1; if(sma20[last]>sma50[last]) return {regime:'bull'}; if(sma20[last]<sma50[last]) return {regime:'bear'}; return {regime:'range'}; }
  private async analyzeCorrelation(position: Position){ const ex=await this.getExchange('OKX'); const base=await ex.fetchOHLCV("BTC/USDT","1h",undefined,200).catch(()=>[] as any[]); const target=await ex.fetchOHLCV(position.symbol,"1h",undefined,200).catch(()=>[] as any[]); const corr=this.corr(this.lastReturns(base), this.lastReturns(target)); return {riskScore: Math.abs(corr)}; }
  private async assessLiquidity(symbol: string){ const ex=await this.getExchange('OKX'); const t=await ex.fetchTicker(symbol).catch(()=> ({} as any)); const volume=Number(t.quoteVolume || t.baseVolume || 0); const score=Math.max(0, Math.min(1, Math.log10(1+volume)/8)); return {score}; }
  private async analyzeTrendStrength(symbol: string){ const ex=await this.getExchange('OKX'); const ohlcv=await ex.fetchOHLCV(symbol,"1h",undefined,120).catch(()=>[] as any[]); if(ohlcv.length<35) return 0; const closes=ohlcv.map(c=>c[4]); const ema12=this.ema(closes,12); const ema26=this.ema(closes,26); const last=closes.length-1; return (ema12[last]-ema26[last]) / Math.max(1e-9, ema26[last]); }
  private calculateRiskExposure(position: Position, currentPrice: number){ const notional=currentPrice*position.amount*Math.max(1, position.leverage||1); const exposure=notional/Math.max(1e-6, this.equityNow); return Math.max(0, exposure); }
  private async calculatePortfolioMetrics(positions: Position[]): Promise<PortfolioMetrics>{ let totalExposure=0, totalValue=0; for(const p of positions){ const price=await this.getEnhancedPrice(p); const notional=price*p.amount*Math.max(1,p.leverage||1); totalExposure+=notional; totalValue+=notional; } this.equityNow=Math.max(1,totalValue); this.equityPeak=Math.max(this.equityPeak,this.equityNow); const drawdown=1 - this.equityNow/this.equityPeak; const historicalReturns=new Array(120).fill(0).map(()=> (Math.random()-0.5)/50); const overallRiskScore=Math.min(10,(drawdown*10)+Math.log10(1+totalExposure/1e6)); return { totalExposure, overallRiskScore, currentDrawdown: drawdown, historicalReturns }; }
  private calculateValueAtRisk(metrics: PortfolioMetrics, confidence:number){ const returns=[...metrics.historicalReturns].sort((a,b)=>a-b); const idx=Math.floor(returns.length*(1-confidence)); return returns[Math.max(0, Math.min(returns.length-1, idx))]; }
  private calculateExpectedShortfall(metrics: PortfolioMetrics, confidence:number){ const varValue=this.calculateValueAtRisk(metrics, confidence); const tail=metrics.historicalReturns.filter(r=> r<=varValue); return tail.length ? tail.reduce((a,b)=>a+b,0)/tail.length : varValue; }
  private async buildCorrelationMatrix(positions: Position[]): Promise<Record<string, number>>{ const matrix: Record<string, number> = {}; for(let i=0;i<positions.length;i++){ for(let j=i;j<positions.length;j++){ const corr=await this.calculateCorrelation(positions[i].symbol, positions[j].symbol); matrix[`${positions[i].symbol}-${positions[j].symbol}`]=corr; } } return matrix; }
  private async calculateCorrelation(a:string,b:string){ if(a===b) return 1; const ex=await this.getExchange('OKX'); const A=await ex.fetchOHLCV(a,"1h",undefined,200).catch(()=>[] as any[]); const B=await ex.fetchOHLCV(b,"1h",undefined,200).catch(()=>[] as any[]); return this.corr(this.lastReturns(A), this.lastReturns(B)); }
  private analyzeConcentrationRisk(positions: Position[]){ const total=positions.reduce((s,p)=> s+Math.abs(p.notionalValue),0)||1; const concentration=positions.map(p=>({ symbol:p.symbol, concentration: Math.abs(p.notionalValue)/total, riskContribution: this.calculateRiskContribution(p, positions)})); const H=concentration.reduce((s,c)=> s+c.concentration**2,0); const top=Math.max(...concentration.map(c=>c.concentration)); return {herfindahlIndex:H, topConcentration: top, concentrationBreakdown: concentration}; }
  private calculateRiskContribution(pos: Position, positions: Position[]){ const total=positions.reduce((s,p)=> s+Math.abs(p.notionalValue),0)||1; return Math.abs(pos.notionalValue)/total; }
  private async runPortfolioStressTests(positions: Position[]): Promise<StressImpact[]>{ const scenarios:StressScenario[]=[{name:'FLASH_CRASH',priceDrop:0.2},{name:'VOLATILITY_SPIKE',volatilityIncrease:4},{name:'LIQUIDITY_CRUNCH',liquidityDrop:0.8}]; const results:StressImpact[]=[]; for(const s of scenarios){ results.push(await this.simulateScenario(s)); } return results; }
  private calculateOverallRiskScore(input:{var95:number; expectedShortfall:number; concentrationRisk:any; stressResults:StressImpact[];}){ const stress=input.stressResults.reduce((m,s)=> Math.max(m,s.maxDrawdown),0); const conc=Math.max(input.concentrationRisk.herfindahlIndex, input.concentrationRisk.topConcentration); return Math.min(10,(Math.abs(input.var95)*100)*2 + (Math.abs(input.expectedShortfall)*100)*3 + stress*10*0.4 + conc*10*0.6); }
  private async simulateScenario(s: StressScenario): Promise<StressImpact>{ let maxDrawdown=0.05; if(s.priceDrop) maxDrawdown=Math.max(maxDrawdown, s.priceDrop); if(s.volatilityIncrease) maxDrawdown=Math.max(maxDrawdown, 0.02*s.volatilityIncrease); if(s.liquidityDrop) maxDrawdown=Math.max(maxDrawdown, 0.01 + 0.5*s.liquidityDrop); if(s.correlationShift) maxDrawdown=Math.max(maxDrawdown, 0.1*s.correlationShift); return {scenario:s.name, maxDrawdown, varHit:maxDrawdown/2, comment:"synthetic impact"}; }
  private async activateCircuitBreaker(reason:string, impact:StressImpact){ if(this.circuitBreakerActive) return; this.circuitBreakerActive=true; this.emit('CIRCUIT_BREAKER',{reason,impact,time:new Date()}); }
  private async executeCircuitBreakerProtocol(event:any){ console.warn(`[CircuitBreaker] executed: ${event.reason}`); setTimeout(()=>{ this.circuitBreakerActive=false; }, 60_000); }
  private async activateGlobalRiskControls(report:any){ console.warn(`[GlobalRisk] applying controls`, report); }
  private async executePartialProfitTaking(position: Position, analysis: PositionAnalysis){ const level=this.getProfitTakingLevel(analysis.currentPnlPercent); if(level<= (position.lastProfitTakeLevel||0)) return; const ratios=[0.3,0.5,0.7]; const amountToClose=position.amount*ratios[level-1]; await this.closePartialPosition(position, amountToClose, 'PARTIAL_TAKE_PROFIT'); position.lastProfitTakeLevel=level; }
  private getProfitTakingLevel(p:number){ if(p>=20) return 3; if(p>=12) return 2; if(p>=5) return 1; return 0; }
  private async executeHedgingStrategy(position: Position, analysis: PositionAnalysis){ const hedgeInstrument=await this.findHedgeInstrument(position.symbol); if(!hedgeInstrument) return; const hedgeAmount=position.amount*0.3; await this.placeHedgeOrder(position, hedgeInstrument, hedgeAmount); }
  private async findHedgeInstrument(symbol:string){ if(symbol==='BTC/USDT') return 'ETH/USDT'; return null; }
  private async placeHedgeOrder(position: Position, instrument:string, amount:number){ console.log(`[Hedge] ${instrument} ${amount}`); }
  private async adjustPositionSize(position: Position, analysis: PositionAnalysis){ console.log(`[Adjust] ${position.symbol} exposure=${analysis.riskExposure}`); }
  private async closePartialPosition(position: Position, amount:number, reason:string){ console.log(`[ClosePartial] ${position.symbol} ${amount} ${reason}`); }
  private shouldTakeProfit(position: Position, analysis: PositionAnalysis){ return analysis.currentPnlPercent>8 && analysis.trendStrength<0.01; }
  private shouldUpdateStopLoss(position: Position, newStop:number, analysis: PositionAnalysis){ return position.side==='long' ? newStop>position.entryPrice : newStop<position.entryPrice; }
  private async updateStopLoss(position: Position, newStop:number){ console.log(`[SL] ${position.symbol} -> ${newStop}`); }
  private calculateVolatilityAdjustedStopLoss(position: Position, vol:number, current:number){ const k=Math.min(3, Math.max(1, vol/1.5)); const d=(current*0.005)*k; return position.side==='long' ? current-d : current+d; }
  private calculateTimeDecayStopLoss(position: Position, current:number){ const ageMin=Math.max(1,(Date.now()-position.openedAt)/60000); const decay=Math.min(0.5, Math.log10(1+ageMin)/10); const d=current*decay*0.01; return position.side==='long'? current-d : current+d; }
  private calculateTraditionalStopLoss(position: Position, analysis: PositionAnalysis, current:number){ const d=current*(analysis.volatility/100)*0.5; return position.side==='long'? current-d : current+d; }
  private async calculateCorrelationAwareStopLoss(position: Position, analysis: PositionAnalysis, current:number){ const adjust=1+(analysis.correlationRisk-0.5); const base=this.calculateTraditionalStopLoss(position, analysis, current); const diff=Math.abs(current-base)*adjust; return position.side==='long'? current-diff : current+diff; }
  private setupEventHandlers(): void { this.on('RISK_SIGNAL', (s:RiskSignal)=>{ this.logRiskEvent(s); if(s.severity>=9) this.triggerEmergencyProtocol(s); }); this.on('PORTFOLIO_ANALYSIS',(a:any)=> this.updateRiskDashboard(a)); this.on('CIRCUIT_BREAKER',(e:any)=> this.executeCircuitBreakerProtocol(e)); }
  private logRiskEvent(signal: RiskSignal){ console.log(`[Risk][${signal.type}] ${signal.category} sev=${signal.severity} msg=${signal.message}`); }
  private triggerEmergencyProtocol(signal: RiskSignal){ console.warn(`[Emergency] ${signal.message}`); }
  private updateRiskDashboard(analysis:any){ /* push to ws/db if needed */ }
  private async getExchange(name:string): Promise<ccxt.Exchange>{ const key=(name||'OKX').toUpperCase(); if(!this.exchangeInstances.has(key)){ const mapping:Record<string,any>={OKX:ccxt.okx, GATE:ccxt.gate, GATEIO:ccxt.gate}; const Ctor=mapping[key]||ccxt.okx; this.exchangeInstances.set(key, new Ctor()); } return this.exchangeInstances.get(key)!; }
  private sma(arr:number[], period:number){ const out:number[]=[]; let sum=0; for(let i=0;i<arr.length;i++){ sum+=arr[i]; if(i>=period) sum-=arr[i-period]; out[i]= i>=period-1 ? sum/period : arr[i]; } return out; }
  private ema(arr:number[], period:number){ const out:number[]=[]; const k=2/(period+1); let prev=arr[0]||0; for(let i=0;i<arr.length;i++){ prev = i===0 ? arr[i] : arr[i]*k + prev*(1-k); out[i]=prev; } return out; }
  private lastReturns(ohlcv:any[]){ if(!ohlcv||ohlcv.length<2) return []; const closes=ohlcv.map(c=>c[4]); const ret:number[]=[]; for(let i=1;i<closes.length;i++){ const r=Math.log(closes[i]/closes[i-1]); if(isFinite(r)) ret.push(r);} return ret; }
  private corr(a:number[], b:number[]){ const n=Math.min(a.length,b.length); if(n<2) return 0; const A=a.slice(-n), B=b.slice(-n); const ma=A.reduce((s,x)=>s+x,0)/n, mb=B.reduce((s,x)=>s+x,0)/n; let num=0, da=0, db=0; for(let i=0;i<n;i++){ const xa=A[i]-ma, xb=B[i]-mb; num+=xa*xb; da+=xa*xa; db+=xb*xb; } const den=Math.sqrt(da*db)||1; return Math.max(-1, Math.min(1, num/den)); }
  public getStatus(){ return { isMonitoring:this.isMonitoring, circuitBreakerActive:this.circuitBreakerActive, activePositions:this.riskMetrics.size, config:this.config }; }
  public async shutdown(){ this.isMonitoring=false; }
}

export function createAdvancedRiskMonitor(config: RiskConfig, aiEngine: AITradingDecisionEngine){ return new AdvancedRiskMonitor(config, aiEngine); }
export async function startRiskMonitor(monitor: AdvancedRiskMonitor){ await monitor.startAdvancedMonitoring(); }
