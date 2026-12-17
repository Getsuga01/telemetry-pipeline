import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend, Counter } from 'k6/metrics';

// Custom metrics
const errorRate = new Rate('errors');
const latency = new Trend('latency');
const successCount = new Counter('success_count');
const failureCount = new Counter('failure_count');

// Test configuration
export const options = {
  stages: [
    { duration: '30s', target: 50 },   // Ramp up to 50 VUs
    { duration: '1m', target: 100 },   // Ramp up to 100 VUs
    { duration: '2m', target: 200 },   // Ramp up to 200 VUs
    { duration: '1m', target: 200 },   // Stay at 200 VUs
    { duration: '30s', target: 0 },    // Ramp down
  ],
  thresholds: {
    // SLO: Error rate < 1%
    'errors': ['rate<0.01'],
    // SLO: 95th percentile latency < 500ms
    'latency': ['p(95)<500'],
    // SLO: Minimum throughput of 500 requests/second
    'http_reqs': ['rate>500'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

function generateEvent() {
  const services = ['api-gateway', 'auth-service', 'payment-service', 'notification-service', 'user-service'];
  const metrics = ['latency_ms', 'error_rate', 'throughput_rps', 'cpu_usage', 'memory_usage'];
  
  return {
    trace_id: `trace-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
    service: services[Math.floor(Math.random() * services.length)],
    metric: metrics[Math.floor(Math.random() * metrics.length)],
    value: Math.random() * 1000,
    timestamp: new Date().toISOString(),
  };
}

export default function () {
  const url = `${BASE_URL}/ingest`;
  const payload = JSON.stringify(generateEvent());
  
  const params = {
    headers: {
      'Content-Type': 'application/json',
    },
  };
  
  const startTime = new Date();
  const res = http.post(url, payload, params);
  const endTime = new Date();
  
  latency.add(endTime - startTime);
  
  const success = check(res, {
    'status is 202 or 429': (r) => r.status === 202 || r.status === 429,
    'response time < 1000ms': (r) => r.timings.duration < 1000,
  });
  
  errorRate.add(!success);
  
  if (success) {
    successCount.add(1);
  } else {
    failureCount.add(1);
  }
  
  // Small sleep to avoid overwhelming the service
  sleep(Math.random() * 0.1);
}

export function handleSummary(data) {
  const summary = {
    'stdout': textSummary(data, { indent: ' ', enableColors: true }),
    'summary.json': JSON.stringify(data),
  };
  
  // Check SLOs
  const errorRateMetric = data.metrics.errors;
  const latencyMetric = data.metrics.latency;
  const httpReqsMetric = data.metrics.http_reqs;
  
  let sloPassed = true;
  let sloMessages = [];
  
  if (errorRateMetric && errorRateMetric.values.rate >= 0.01) {
    sloPassed = false;
    sloMessages.push(`❌ Error rate SLO failed: ${(errorRateMetric.values.rate * 100).toFixed(2)}% (threshold: <1%)`);
  } else {
    sloMessages.push(`✅ Error rate SLO passed: ${(errorRateMetric?.values.rate * 100 || 0).toFixed(2)}%`);
  }
  
  if (latencyMetric && latencyMetric.values['p(95)'] >= 500) {
    sloPassed = false;
    sloMessages.push(`❌ Latency SLO failed: p95=${latencyMetric.values['p(95)'].toFixed(2)}ms (threshold: <500ms)`);
  } else {
    sloMessages.push(`✅ Latency SLO passed: p95=${latencyMetric?.values['p(95)']?.toFixed(2) || 'N/A'}ms`);
  }
  
  if (httpReqsMetric && httpReqsMetric.values.rate <= 500) {
    sloPassed = false;
    sloMessages.push(`❌ Throughput SLO failed: ${httpReqsMetric.values.rate.toFixed(2)} req/s (threshold: >500 req/s)`);
  } else {
    sloMessages.push(`✅ Throughput SLO passed: ${httpReqsMetric?.values.rate?.toFixed(2) || 'N/A'} req/s`);
  }
  
  console.log('\n=== SLO Results ===');
  sloMessages.forEach(msg => console.log(msg));
  console.log(`Overall: ${sloPassed ? '✅ PASSED' : '❌ FAILED'}`);
  
  return summary;
}

function textSummary(data, options) {
  const indent = options.indent || '';
  const colors = options.enableColors;
  
  let output = '';
  output += `${indent}k6 Test Summary\n`;
  output += `${indent}================\n\n`;
  
  output += `${indent}Total Requests: ${data.metrics.http_reqs?.values.count || 0}\n`;
  output += `${indent}Request Rate: ${data.metrics.http_reqs?.values.rate?.toFixed(2) || 0} req/s\n`;
  output += `${indent}Error Rate: ${(data.metrics.errors?.values.rate * 100 || 0).toFixed(2)}%\n`;
  output += `${indent}Avg Latency: ${data.metrics.latency?.values.avg?.toFixed(2) || 0}ms\n`;
  output += `${indent}P95 Latency: ${data.metrics.latency?.values['p(95)']?.toFixed(2) || 0}ms\n`;
  output += `${indent}P99 Latency: ${data.metrics.latency?.values['p(99)']?.toFixed(2) || 0}ms\n`;
  
  return output;
}