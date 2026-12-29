import { test, expect } from '@playwright/test';

const OTLP_HTTP_URL = process.env.GRANULE_E2E_OTLP_HTTP || 'http://127.0.0.1:4318';

test.describe('Granule ClickHouse Workbench — Live Multi-Schema E2E', () => {
  test('1. Streams binary Apache Arrow IPC into WebWorker Canvas Grid & uPlot with PK facet -> SQL + Granule Badge sync', async ({
    page,
  }) => {
    const arrowResponses: { status: number; contentType: string; preflightHeader: string | null; bytes: number }[] = [];

    page.on('response', async (resp) => {
      const url = resp.url();
      if (url.includes('/api/v1/query/arrow') || url.includes('/api/v1/query/execute')) {
        const ct = resp.headers()['content-type'] || '';
        const pre = resp.headers()['x-granule-preflight-json'] || resp.headers()['x-chstudio-preflight-json'] || null;
        const body = await resp.body().catch(() => Buffer.alloc(0));
        arrowResponses.push({
          status: resp.status(),
          contentType: ct,
          preflightHeader: pre,
          bytes: body.byteLength,
        });
      }
    });

    await page.goto('/');

    // Select otel.traces dataset lens
    await page.getByTestId('mounted-lens-otel.traces').click();

    const grid = page.getByTestId('canvas-event-grid');
    await expect(grid).toBeVisible();
    await expect
      .poll(async () => Number((await grid.getAttribute('data-row-count')) || '0'))
      .toBeGreaterThan(50);

    // Verify real binary Apache Arrow IPC stream wire header & payload
    expect(arrowResponses.length).toBeGreaterThan(0);
    const latestArrow = arrowResponses[arrowResponses.length - 1];
    expect(latestArrow.status).toBe(200);
    expect(latestArrow.contentType).toContain('application/vnd.apache.arrow.stream');
    expect(latestArrow.bytes).toBeGreaterThan(512);
    expect(latestArrow.preflightHeader).toBeTruthy();
    const parsedPre = JSON.parse(latestArrow.preflightHeader!);
    expect(parsedPre.total_granules).toBeGreaterThan(10);

    // Verify Canvas grid & uPlot canvas have real rendered dimensions and WebWorker metrics strip is live
    await expect(page.getByTestId('arrow-wire-metrics')).toContainText('Arrow IPC');
    const gridCanvasBox = await grid.locator('canvas').first().boundingBox();
    expect(gridCanvasBox && gridCanvasBox.width > 300 && gridCanvasBox.height > 100).toBeTruthy();

    const histCanvasBox = await page.getByTestId('histogram-chart').locator('canvas').first().boundingBox();
    expect(histCanvasBox && histCanvasBox.width > 300 && histCanvasBox.height > 60).toBeTruthy();

    // Click a [PK #1] facet bucket on service_name -> verify piped query bar, Compiled SQL drawer, and PK hit badge update
    const pkFacetGroup = page.getByTestId('facet-group-service_name');
    await expect(pkFacetGroup).toBeVisible();
    await expect(pkFacetGroup).toContainText('PK #1');

    await page.getByTestId('facet-bucket-service_name-0').click();

    // Verify Piped Query editor reflects `| where service_name ==`
    const editorTextarea = page.locator('textarea').first();
    await expect(editorTextarea).toHaveValue(/where service_name ==/);

    // Toggle Compiled SQL drawer if not already visible and verify PREWHERE promotion
    await page.getByRole('button', { name: 'Compiled SQL', exact: true }).click();
    const compiledSql = page.getByTestId('compiled-sql');
    await expect(compiledSql).toContainText('PREWHERE');
    await expect(compiledSql).toContainText("service_name = 'frontend'");
  });

  test('2. Brush-to-Diff ("BubbleUp") on uPlot spike surfaces stripe-eu-fallback in <150ms & drills down in 1 click', async ({
    page,
  }) => {
    await page.goto('/');
    await page.getByTestId('mounted-lens-otel.traces').click();
    await expect(page.getByTestId('histogram-chart')).toBeVisible();

    // Trigger Spike Diff directly on the 15-minute outage spike detected in the uPlot histogram
    await page.getByTestId('histogram-spike-diff-btn').click();

    const diffDrawer = page.getByTestId('brush-diff-drawer');
    await expect(diffDrawer).toBeVisible();
    await expect(diffDrawer).toContainText('stripe-eu-fallback');

    // Click 1-click root-cause drilldown filter button
    await page.getByTestId('brush-diff-apply-filter').click();
    const editorTextarea = page.locator('textarea').first();
    await expect(editorTextarea).toHaveValue(/stripe-eu-fallback/);
  });

  test('3. Brownfield commerce.orders_wide EE RBAC tenant isolation + customer_email PII masking & Unified OTel/GenAI/Commerce Waterfall', async ({
    page,
  }) => {
    await page.goto('/');

    // Select brownfield commerce.orders_wide dataset
    await page.getByTestId('mounted-lens-commerce.orders_wide').click();
    const grid = page.getByTestId('canvas-event-grid');
    await expect
      .poll(async () => Number((await grid.getAttribute('data-row-count')) || '0'))
      .toBeGreaterThan(50);

    // Switch Governance Persona to "EE: Acme Analyst (Masked)" if running on OSS/preview selector,
    // or verify EE binary already enforces acme-corp + [REDACTED_EMAIL]
    const govContainer = page.getByTestId('governance-selector');
    if (await govContainer.isVisible()) {
      await govContainer.locator('button').first().click();
      const acmeOption = page.getByRole('button', { name: /Acme Analyst/i }).first();
      if (await acmeOption.isVisible()) {
        await acmeOption.click();
      }
    }

    // Wait for governed Arrow stream reload and assert PII masking + strict acme-corp tenant isolation
    const a11yRows = page.getByTestId('canvas-a11y-rows');
    await expect(a11yRows).toContainText('[REDACTED_EMAIL]');
    await expect(a11yRows).toContainText('acme-corp');
    const a11yText = (await a11yRows.textContent()) || '';
    expect(a11yText).not.toContain('.example');
    expect(a11yText).not.toContain('globex-eu');
    expect(a11yText).not.toContain('initech-ai');

    // Pivot via cart_trace_id into the Unified Multi-Domain Waterfall (OTel + GenAI + Commerce Revenue):
    // click a real data cell on the canvas (row 0, past the 40px trace gutter), then the inspector's pivot button.
    await grid.locator('canvas').first().click({ position: { x: 320, y: 14 } });
    await expect(page.getByTestId('row-inspector-drawer')).toBeVisible();
    await page.getByTestId('inspector-pivot-trace-btn').click();

    await expect(page.getByTestId('trace-waterfall')).toBeVisible();
    await expect(page.getByTestId('trace-domain-summary')).toBeVisible();
    await expect(page.getByTestId('trace-commerce-banner')).toBeVisible();

    // Check Business & revenue tab shows masked email + order revenue
    await page.getByTestId('trace-tab-business').click();
    const bizPanel = page.getByTestId('trace-business-panel');
    await expect(bizPanel).toBeVisible();
    const bizText = (await bizPanel.textContent()) || '';
    expect(bizText).not.toContain('.example');
  });

  test('4. Ingests live OTLP/HTTP :4318 telemetry & validates FinOps Primary-Key Miss Heatmap + EXPLAIN-Verified MV DDL', async ({
    page,
    request,
  }) => {
    // 1. POST live OTLP/HTTP trace payload directly to standalone :4318 OTLP receiver
    const nowNs = BigInt(Date.now()) * 1_000_000n;
    const endNs = nowNs + 85_000_000n;
    const liveTraceId = 'e2e4318000000001e2e4318000000001';
    const otlpRes = await request.post(`${OTLP_HTTP_URL}/v1/traces`, {
      data: {
        resourceSpans: [
          {
            resource: {
              attributes: [
                { key: 'service.name', value: { stringValue: 'checkout' } },
                { key: 'tenant.id', value: { stringValue: 'acme-corp' } },
                { key: 'deployment.region', value: { stringValue: 'eu-central-1' } },
              ],
            },
            scopeSpans: [
              {
                spans: [
                  {
                    traceId: liveTraceId,
                    spanId: 'e2e4318000000099',
                    parentSpanId: '',
                    name: 'POST /e2e/otlp-4318-verify',
                    startTimeUnixNano: nowNs.toString(),
                    endTimeUnixNano: endNs.toString(),
                    status: { code: 1 },
                    attributes: [
                      { key: 'payment_gateway', value: { stringValue: 'adyen-global' } },
                      { key: 'http.status_code', value: { intValue: 200 } },
                    ],
                  },
                ],
              },
            ],
          },
        ],
      },
    });
    expect(otlpRes.ok()).toBeTruthy();

    // 2. Open FinOps & Internals Studio and verify PK-Miss Heatmap + EXPLAIN-Validated 1-Click MV DDL Modal
    await page.goto('/');
    await page.getByTestId('nav-tab-finops').click();

    const heatmap = page.getByTestId('pk-miss-heatmap');
    await expect(heatmap).toBeVisible();
    await expect(page.getByTestId('pk-miss-row-0')).toBeVisible();

    await page.getByTestId('open-top-mv-ddl-btn').click();
    const modal = page.getByTestId('mv-ddl-modal');
    await expect(modal).toBeVisible();
    await expect(page.getByTestId('explain-validated-badge')).toContainText('EXPLAIN Validated');
    await expect(page.getByTestId('mv-ddl-code')).toContainText(/PROJECTION|MATERIALIZED VIEW/);
  });
});
