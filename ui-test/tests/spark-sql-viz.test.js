/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * @jest-environment jsdom
 */

import { readFileSync } from 'fs';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { jest } from '@jest/globals';
import '../../core/src/main/resources/org/apache/spark/ui/static/jquery.min.js';

// spark-sql-viz.js is a classic (non-module) script, so read it and return the helpers under test.
const __dirname = dirname(fileURLToPath(import.meta.url));
const vizPath = join(
  __dirname,
  '../../sql/core/src/main/resources/org/apache/spark/sql/execution/ui/static/spark-sql-viz.js');
const src = readFileSync(vizPath, 'utf8');

document.body.innerHTML = '<button id="plan-viz-download-btn"></button>';
const { buildMetricsTable, filterMetricRows, postprocessForAdditionalMetrics } = new Function(
  src + '\nreturn { buildMetricsTable, filterMetricRows, postprocessForAdditionalMetrics };')();

// A size metric renders a nested Total/Min/Med/Max stat sub-table inside its value cell.
const SIZE_VALUE =
  'total (min, med, max (stageId: taskId))\n25.0 MiB (3.8 MiB, N/A, 4.8 MiB (stage 2.0: task 4))';

function renderPanel(metrics) {
  document.body.innerHTML = buildMetricsTable(metrics, false, true);
  return document.body;
}

test('filterMetricRows keeps the matched metric value visible', function () {
  const body = renderPanel([
    { name: 'shuffle bytes written', value: SIZE_VALUE, type: 'size' },
    { name: 'number of output rows', value: '10', type: 'sum' }
  ]);

  filterMetricRows(body, 'shuffle');

  const outerRows = [...body.querySelectorAll('table.sortable > tbody > tr')];
  const matched = outerRows.find(r => /shuffle bytes written/.test(r.cells[0].textContent));
  const other = outerRows.find(r => /output rows/.test(r.cells[0].textContent));

  expect(matched.style.display).toBe('');
  expect(other.style.display).toBe('none');

  // The nested stat sub-table rows must not be hidden, else the value renders blank.
  const statRows = matched.querySelectorAll('td table tr');
  expect(statRows.length).toBeGreaterThan(0);
  statRows.forEach(r => expect(r.style.display).not.toBe('none'));
  expect(matched.cells[1].textContent).toContain('25.0 MiB');
});

test('filterMetricRows restores all rows when the query is cleared', function () {
  const body = renderPanel([
    { name: 'shuffle bytes written', value: SIZE_VALUE, type: 'size' },
    { name: 'number of output rows', value: '10', type: 'sum' }
  ]);

  filterMetricRows(body, 'shuffle');
  filterMetricRows(body, '');

  body.querySelectorAll('table.sortable > tbody > tr')
    .forEach(r => expect(r.style.display).toBe(''));
});

test('an average metric of 1,000 or more renders its min, med, max and task', function () {
  // The stage link needs these globals of the page.
  window.uiRoot = '';
  window.appBasePath = '';
  document.body.innerHTML = buildMetricsTable([{
    name: 'avg hash probes per key',
    value: '(min, med, max (stageId: taskId)):\n' +
      '(30,000, 30,000.5, 1,250,000 (stage 3.0: task 12))',
    type: 'average'
  }], true, false);

  const statRow = document.body.querySelector('td table tbody tr');
  expect([...statRow.cells].map(c => c.textContent))
    .toEqual(['30,000', '30,000.5', '1,250,000', '3.0', '12']);
});

test('a V2 custom metric in the size format renders its total, min, med and max', function () {
  // A Python data source reports its size metrics in the size format under a V2 custom type.
  document.body.innerHTML = buildMetricsTable([{
    name: 'data sent to Python workers',
    value: 'total (min, med, max (stageId: taskId))\n' +
      '1.2 KiB (300.0 B, 400.0 B, 500.0 B (driver))',
    type: 'v2Custom_org.apache.spark.sql.execution.datasources.v2.python.PythonCustomMetric'
  }], false, false);

  const statTable = document.body.querySelector('td table');
  expect([...statTable.querySelectorAll('th')].map(c => c.textContent))
    .toEqual(['Total', 'Min', 'Med', 'Max']);
  expect([...statTable.querySelectorAll('td')].map(c => c.textContent))
    .toEqual(['1.2 KiB', '300.0 B', '400.0 B', '500.0 B (driver)']);
});

test('a metric of an unknown type renders its total, stage and task', function () {
  // The stage link needs these globals of the page.
  window.uiRoot = '';
  window.appBasePath = '';
  document.body.innerHTML = buildMetricsTable([{
    name: 'engine metric',
    value: 'total (min, med, max (stageId: taskId))\n' +
      '[unknown] 6 ([unknown] 1, [unknown] 2, [unknown] 3 (stage 1.0: task 7))',
    type: 'someEngineType'
  }], true, false);

  const statTable = document.body.querySelector('td table');
  expect([...statTable.querySelectorAll('th')].map(c => c.textContent))
    .toEqual(['Total', 'Min', 'Med', 'Max', 'Stage', 'Task']);
  expect([...statTable.querySelectorAll('td')].map(c => c.textContent))
    .toEqual(['[unknown] 6', '[unknown] 1', '[unknown] 2', '[unknown] 3', '1.0', '7']);
});

// postprocessForAdditionalMetrics() runs on every render, including each detailed-mode re-render.
test('postprocessForAdditionalMetrics does not stack click handlers across renders', function () {
  document.body.innerHTML = '<input type="checkbox" id="stageId-and-taskId-checkbox">';
  window.localStorage.setItem('stageId-and-taskId-checked', 'true');
  postprocessForAdditionalMetrics();
  postprocessForAdditionalMetrics();
  postprocessForAdditionalMetrics();

  // The saved checkbox state is still restored.
  const checkbox = document.getElementById('stageId-and-taskId-checkbox');
  expect(checkbox.checked).toBe(true);

  // Each run of the click handler saves the checkbox state once.
  const setItem = jest.spyOn(Storage.prototype, 'setItem');
  checkbox.click();
  expect(setItem.mock.calls).toEqual([['stageId-and-taskId-checked', false]]);
  setItem.mockRestore();
});
