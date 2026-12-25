import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import {
  convertWildcardToRegex,
  extractRulesFromMalformedLines,
  isIpAddress,
  isValidWildcard,
  parseSourceContent,
  ultimateDomainExtractor,
} from "../src/parser.ts";

test("isIpAddress validates IPv4 and IPv6 strictly", () => {
  assert.equal(isIpAddress("0.0.0.0"), true);
  assert.equal(isIpAddress("127.0.0.1"), true);
  assert.equal(isIpAddress("::1"), true);
  assert.equal(isIpAddress("fe80::1"), true);
  assert.equal(isIpAddress("::ffff:127.0.0.1"), true);
  assert.equal(isIpAddress("256.0.0.1"), false);
  assert.equal(isIpAddress("ads.example.com"), false);
  assert.equal(isIpAddress("0.0.0.0.0"), false);
});

test("ultimateDomainExtractor matches locdomain.py behavior", () => {
  assert.equal(ultimateDomainExtractor("||ads.example.com^$third-party"), "ads.example.com");
  assert.equal(ultimateDomainExtractor("||tracker.test.vn^"), "tracker.test.vn");
  assert.equal(ultimateDomainExtractor("  SUB.Example.COM. "), "sub.example.com");
  assert.equal(ultimateDomainExtractor("@@||click.redditmail.com^|"), null);
  assert.equal(ultimateDomainExtractor("||ad.*.example.com^"), null);
  assert.equal(ultimateDomainExtractor("/regex/"), null);
  assert.equal(ultimateDomainExtractor("127.0.0.1"), null);
  // Note: locdomain.py strips '^*-._| ' from both ends before checking leading/trailing '-'
  assert.equal(ultimateDomainExtractor("-bad.example.com"), "bad.example.com");
  assert.equal(ultimateDomainExtractor("bad.example.com-"), "bad.example.com");
  assert.equal(ultimateDomainExtractor("nodot"), null);
  assert.equal(ultimateDomainExtractor("bad(domain).com"), null);
});

test("parseSourceContent handles hosts entries, inline comments, ABP, and ignored hosts", () => {
  const sample = `
    # Comment line
    ! AdBlock comment
    <html>ignored</html>
    0.0.0.0 localhost
    0.0.0.0 ads.one.com tracker.two.com # inline comment ignored.com
    ::1 ip6-localhost
    ::1 ipv6.ad.example
    ||popup.bad.site^$important
    ||*.wildcard.bad.site^
    @@||allow.good.site^|
    /^(a|c)\\.bad\\.com$/
    plain.domain.org
    127.0.0.1   bad(chars).com
  `;

  const parsed = parseSourceContent(sample);
  assert.deepEqual(Array.from(parsed.domains).sort(), [
    "ads.one.com",
    "ipv6.ad.example",
    "plain.domain.org",
    "popup.bad.site",
    "tracker.two.com",
  ]);
  assert.ok(parsed.malformedLines.has("||*.wildcard.bad.site^"));
  assert.ok(parsed.malformedLines.has("@@||allow.good.site^|"));
  assert.ok(parsed.malformedLines.has("/^(a|c)\\.bad\\.com$/"));
  assert.ok(parsed.malformedLines.has("127.0.0.1   bad(chars).com"));
  assert.equal(parsed.domains.has("ignored.com"), false);
  assert.equal(parsed.domains.has("localhost"), false);
  assert.equal(parsed.domains.has("ip6-localhost"), false);
});

test("wildcard and rule extraction match tailencf.py against real workspace files", () => {
  assert.equal(isValidWildcard("||ad-*.example.com^"), true);
  assert.equal(isValidWildcard("plain.example.com"), false);
  assert.equal(isValidWildcard("://*.example.com^"), false);
  assert.equal(
    convertWildcardToRegex("||ad-*.example.com^", true),
    "(^|\\.)ad\\-.*\\.example\\.com$",
  );

  const allowPath = path.resolve(import.meta.dirname, "fixtures/allow.txt");
  const allowLines = fs.readFileSync(allowPath, "utf8").split(/\r?\n/);
  const allowExtracted = extractRulesFromMalformedLines(allowLines);
  assert.equal(allowExtracted.whitelistDomains.length, 8);
  assert.ok(allowExtracted.whitelistDomains.includes("click.redditmail.com"));
  assert.ok(allowExtracted.whitelistDomains.includes("tracking.zalopay.vn"));

  const blockPath = path.resolve(import.meta.dirname, "fixtures/block.txt");
  const blockParsed = parseSourceContent(fs.readFileSync(blockPath, "utf8"));
  assert.ok(blockParsed.domains.size >= 60);
  assert.equal(blockParsed.malformedLines.size, 0);

  const domainloiPath = path.resolve(import.meta.dirname, "fixtures/domainloi.txt");
  const domainloiLines = fs.readFileSync(domainloiPath, "utf8").split(/\r?\n/);
  const rules = extractRulesFromMalformedLines(domainloiLines);
  assert.ok(rules.whitelistDomains.length > 150, `Expected >150 whitelist domains, got ${rules.whitelistDomains.length}`);
  assert.ok(rules.blockRegexExpressions.length > 200, `Expected >200 block regexes, got ${rules.blockRegexExpressions.length}`);
  assert.ok(rules.whitelistRegexExpressions.length >= 1, `Expected >=1 whitelist regex, got ${rules.whitelistRegexExpressions.length}`);
});
