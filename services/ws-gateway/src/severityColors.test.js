import test from 'node:test';
import assert from 'node:assert/strict';
import {
  SEVERITY_COLOR_KEYS,
  SEVERITY_COLOR_DEFAULTS,
  defaultSeverityColors,
  mergeSeverityColors,
  validateSetSeverityColors,
  severityColorsFrame,
  cleanHexColor,
} from './severityColors.js';

test('defaults cover every severity with a valid hex colour', () => {
  const d = defaultSeverityColors();
  for (const c of SEVERITY_COLOR_DEFAULTS) {
    assert.ok(d[c.key]);
    assert.match(d[c.key].color, /^#[0-9a-f]{6}$/);
  }
});

test('cleanHexColor normalises short and long hex, rejects junk', () => {
  assert.equal(cleanHexColor('#ABC'), '#aabbcc');
  assert.equal(cleanHexColor(' #DC2626 '), '#dc2626');
  assert.equal(cleanHexColor('red'), '');
  assert.equal(cleanHexColor('#12345'), '');
});

test('mergeSeverityColors applies valid overrides and ignores unknown keys', () => {
  const m = mergeSeverityColors({
    CRITICAL: { color: '#00FF00' },
    NOPE: { color: '#000000' },
    WARNING: { color: 'not-a-colour' },
  });
  assert.equal(m.CRITICAL.color, '#00ff00');
  assert.equal(m.NOPE, undefined);
  assert.equal(m.WARNING.color, defaultSeverityColors().WARNING.color);
});

test('validateSetSeverityColors accepts a well-formed frame', () => {
  const v = validateSetSeverityColors({
    op: 'setSeverityColors',
    by: 'alice',
    colors: { CRITICAL: { color: '#FF0000' } },
  });
  assert.equal(v.ok, true);
  assert.equal(v.by, 'alice');
  assert.deepEqual(v.colors.CRITICAL, { color: '#ff0000' });
});

test('validateSetSeverityColors rejects unknown severities and bad colours', () => {
  assert.equal(validateSetSeverityColors({
    op: 'setSeverityColors', colors: { NOPE: { color: '#ff0000' } },
  }).code, 'unknown_severity');
  assert.equal(validateSetSeverityColors({
    op: 'setSeverityColors', colors: { CRITICAL: { color: 'red' } },
  }).code, 'bad_color');
  assert.equal(validateSetSeverityColors({ op: 'setSeverityColors', colors: {} }).code, 'bad_colors');
});

test('the frame carries the palette', () => {
  const frame = JSON.parse(severityColorsFrame({ CRITICAL: { color: '#ff0000' } }));
  assert.equal(frame.op, 'severityColors');
  assert.equal(frame.colors.CRITICAL.color, '#ff0000');
});

test('every severity key is covered', () => {
  assert.deepEqual(SEVERITY_COLOR_KEYS, SEVERITY_COLOR_DEFAULTS.map((c) => c.key));
});
