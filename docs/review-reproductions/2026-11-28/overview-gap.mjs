import { createDashboardState, collectTraffic } from '../../../can-cache-agent/src/main/resources/META-INF/resources/agent/modules/model.js';
import { createComparisonState, collectNodeTraffic, interruptComparison } from '../../../can-cache-agent/src/main/resources/META-INF/resources/agent/modules/comparison.js';
const state = createDashboardState(), comparison = createComparisonState();
const snapshot = (s,b) => ({now:new Date(1800000000000+s*1000).toISOString(),startedAt:'agent-1',bytesIn:b,bytesOut:0,instances:['a','b'].map(address=>({address,bytesIn:b,bytesOut:0,errorCount:0,totalConnections:1}))});
for (const [s,b] of [[0,0],[3,300]]) {collectTraffic(state,snapshot(s,b));collectNodeTraffic(comparison,snapshot(s,b));}
interruptComparison(comparison); // Exactly the existing app.js onError behavior.
collectTraffic(state,snapshot(63,60300));collectNodeTraffic(comparison,snapshot(63,60300));
console.log(JSON.stringify({after60sOutage:{overviewDisplayedRate:state.samples.at(-1).incoming,overviewSampleTimes:state.samples.map(s=>s.time),comparisonLatest:comparison.latest}},null,2));
const longGap = createDashboardState(); collectTraffic(longGap,snapshot(0,0));collectTraffic(longGap,snapshot(600,60000));
console.log(JSON.stringify({after10MinuteOutageIn90SecondWindow:{displayedRate:longGap.samples.at(-1).incoming,samples:longGap.samples.length,actualMeasurementSeconds:600}},null,2));
