import { IGNORED_HOSTS } from "./types.ts";

const FORBIDDEN_DOMAIN_CHARS = /[()[\]{}<>:\\]/;
const ONLY_DIGITS_AND_DOTS = /^[\d.]+$/;
const VALID_DOMAIN_CHARS = /^[a-z0-9.-]+$/i;
const STRICT_DOMAIN_REGEX = /^[a-zA-Z0-9][a-zA-Z0-9\-.]*[a-zA-Z0-9]$/;
const VALID_WILDCARD_CHARS = /^[a-zA-Z0-9\-*.]+$/;
const STARTS_WITH_DIGIT_OR_DOT = /^[\d.]/;

/**
 * Match Python's `str.strip(chars)`: remove any leading/trailing char present in `chars`.
 */
export function stripChars(value: string, chars: string): string {
  let start = 0;
  let end = value.length;
  while (start < end && chars.includes(value[start])) {
    start++;
  }
  while (end > start && chars.includes(value[end - 1])) {
    end--;
  }
  return value.slice(start, end);
}

/**
 * Match Python's `re.escape()` for domain/wildcard characters (including `-`).
 */
export function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\-]/g, "\\$&");
}

function isValidIpv4(value: string): boolean {
  const parts = value.split(".");
  if (parts.length !== 4) return false;
  for (const part of parts) {
    if (!/^\d{1,3}$/.test(part)) return false;
    const num = Number(part);
    if (num < 0 || num > 255) return false;
  }
  return true;
}

function isValidIpv6(value: string): boolean {
  if (!value.includes(":")) return false;
  // Strip optional zone ID (e.g. fe80::1%eth0)
  const zoneIdx = value.indexOf("%");
  const addr = zoneIdx === -1 ? value : value.slice(0, zoneIdx);
  if (!addr || addr.includes(":::")) return false;

  const doubleColonParts = addr.split("::");
  if (doubleColonParts.length > 2) return false;

  const parseGroups = (segment: string, allowTrailingIpv4: boolean): number | null => {
    if (!segment) return 0;
    const groups = segment.split(":");
    let count = 0;
    for (let i = 0; i < groups.length; i++) {
      const g = groups[i];
      if (allowTrailingIpv4 && i === groups.length - 1 && g.includes(".")) {
        if (!isValidIpv4(g)) return null;
        count += 2;
      } else {
        if (!/^[0-9a-fA-F]{1,4}$/.test(g)) return null;
        count += 1;
      }
    }
    return count;
  };

  if (doubleColonParts.length === 2) {
    const left = parseGroups(doubleColonParts[0], false);
    const right = parseGroups(doubleColonParts[1], true);
    if (left === null || right === null) return false;
    return left + right < 8;
  }

  const total = parseGroups(addr, true);
  return total === 8;
}

/**
 * Equivalent to Python's `ipaddress.ip_address()`.
 */
export function isIpAddress(value: string): boolean {
  return isValidIpv4(value) || isValidIpv6(value);
}

/**
 * Direct TypeScript port of `ultimate_domain_extractor()` from `locdomain.py`.
 */
export function ultimateDomainExtractor(potentialDomain: string): string | null {
  let domain = potentialDomain.trim();

  if (domain.startsWith("/") || FORBIDDEN_DOMAIN_CHARS.test(domain)) {
    return null;
  }

  if (domain.startsWith("||")) {
    domain = domain.slice(2);
    const caretPos = domain.indexOf("^");
    if (caretPos !== -1) {
      domain = domain.slice(0, caretPos);
    }
    const dollarPos = domain.indexOf("$");
    if (dollarPos !== -1) {
      domain = domain.slice(0, dollarPos);
    }
  }

  if (domain.startsWith("@@")) {
    return null;
  }

  if (domain.includes("*")) {
    return null;
  }

  domain = stripChars(domain, "^*-._| ");

  if (
    !domain ||
    !domain.includes(".") ||
    domain.startsWith("-") ||
    domain.endsWith("-") ||
    ONLY_DIGITS_AND_DOTS.test(domain) ||
    !VALID_DOMAIN_CHARS.test(domain)
  ) {
    return null;
  }

  return domain.toLowerCase();
}

export interface ParsedSourceContent {
  domains: Set<string>;
  malformedLines: Set<string>;
}

/**
 * Parse a hosts / ABP / domain-only source file, matching `locdomain.py` behavior.
 */
export function parseSourceContent(content: string): ParsedSourceContent {
  const domains = new Set<string>();
  const malformedLines = new Set<string>();

  const lines = content.split(/\r?\n/);
  for (const rawLine of lines) {
    const lineStrip = rawLine.trim();
    if (
      !lineStrip ||
      lineStrip.startsWith("#") ||
      lineStrip.startsWith("!") ||
      lineStrip.startsWith("<")
    ) {
      continue;
    }

    const parts = lineStrip.split(/\s+/);
    const isHostsEntry = parts.length > 1 && isIpAddress(parts[0]);

    if (isHostsEntry) {
      for (let i = 1; i < parts.length; i++) {
        const part = parts[i];
        if (part.startsWith("#")) break;
        const cleaned = ultimateDomainExtractor(part);
        if (cleaned && !IGNORED_HOSTS.has(cleaned)) {
          domains.add(cleaned);
        } else if (part) {
          malformedLines.add(lineStrip);
        }
      }
    } else {
      const cleaned = ultimateDomainExtractor(parts[0]);
      if (cleaned && !IGNORED_HOSTS.has(cleaned)) {
        domains.add(cleaned);
      } else if (parts[0]) {
        malformedLines.add(lineStrip);
      }
    }
  }

  return { domains, malformedLines };
}

/**
 * Port of `is_valid_wildcard()` from `tailencf.py`.
 */
export function isValidWildcard(line: string): boolean {
  if (!line.startsWith("||") && !line.includes("*")) {
    return false;
  }
  const cleanedLine = stripChars(line, "^|").replace(/^\|+/, "");
  if (
    !cleanedLine.includes(".") ||
    cleanedLine.startsWith("://") ||
    STARTS_WITH_DIGIT_OR_DOT.test(cleanedLine) ||
    !VALID_WILDCARD_CHARS.test(cleanedLine)
  ) {
    return false;
  }
  return true;
}

/**
 * Port of `convert_wildcard_to_regex()` from `tailencf.py`.
 */
export function convertWildcardToRegex(line: string, hasDoublePipe: boolean): string {
  const cleanedDomain = stripChars(line, "^-|").replace(/^\|+/, "");
  const parts = cleanedDomain.split(".");
  if (parts.length < 2) {
    throw new Error(`Invalid wildcard: ${line}`);
  }

  const prefixRegex = escapeRegex(parts[0]).replace(/\\\*/g, ".*");
  const rest = parts.slice(1).join(".");
  let regexPattern: string;
  if (rest === "") {
    regexPattern = `${prefixRegex}\\.[a-z0-9.-]+$`;
  } else {
    const domainRegex = escapeRegex(rest).replace(/\\\*/g, ".*");
    regexPattern = `${prefixRegex}\\.${domainRegex}$`;
  }
  if (hasDoublePipe) {
    regexPattern = `(^|\\.)${regexPattern}`;
  }
  return regexPattern;
}

function isAcceptableSlashRegex(regexPattern: string): boolean {
  if (
    regexPattern.toLowerCase().includes("http") ||
    regexPattern.includes(":") ||
    STARTS_WITH_DIGIT_OR_DOT.test(regexPattern) ||
    regexPattern.endsWith("\\.\\*$") ||
    regexPattern.endsWith("\\.\\w+\\$") ||
    regexPattern.includes(".*\\..*\\.")
  ) {
    return false;
  }

  try {
    new RegExp(regexPattern);
  } catch {
    return false;
  }

  const testDomain = regexPattern
    .replace(/\\\./g, ".")
    .replace(/\\\*/g, "a")
    .replace(/\[a-zA-Z0-9\\-\\\.\]\+/g, "example");

  return /^[a-zA-Z0-9\-.]+$/.test(testDomain);
}

export interface ExtractedRules {
  blockRegexExpressions: string[];
  whitelistDomains: string[];
  whitelistRegexExpressions: string[];
  invalidRegexLines: string[];
}

/**
 * Port of both `extract_regex_wildcard_domains()` and
 * `extract_whitelist_domains_and_expressions()` from `tailencf.py`.
 */
export function extractRulesFromMalformedLines(lines: Iterable<string>): ExtractedRules {
  const blockRegexSet = new Set<string>();
  const whitelistDomainSet = new Set<string>();
  const whitelistRegexSet = new Set<string>();
  const invalidRegexLines: string[] = [];

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;

    if (line.startsWith("@@")) {
      const cleanedLine = stripChars(line.slice(2), "^|");

      if (cleanedLine.startsWith("/") && cleanedLine.endsWith("/") && cleanedLine.length > 2) {
        const regexPattern = cleanedLine.slice(1, -1);
        if (isAcceptableSlashRegex(regexPattern)) {
          whitelistRegexSet.add(`any(dns.domains[*] matches "${regexPattern}")`);
        }
      } else if (cleanedLine.includes("*") || cleanedLine.startsWith("||")) {
        const hasDoublePipe = line.startsWith("@@||");
        if (
          !cleanedLine.includes(".") ||
          cleanedLine.startsWith("://") ||
          cleanedLine.endsWith(".gif") ||
          cleanedLine.endsWith(".wasm") ||
          cleanedLine.endsWith(".pics") ||
          STARTS_WITH_DIGIT_OR_DOT.test(cleanedLine) ||
          !VALID_WILDCARD_CHARS.test(cleanedLine)
        ) {
          continue;
        }
        try {
          const regexPattern = convertWildcardToRegex(cleanedLine, hasDoublePipe);
          new RegExp(regexPattern);
          whitelistRegexSet.add(`any(dns.domains[*] matches "${regexPattern}")`);
        } catch {
          invalidRegexLines.push(line);
        }
      } else if (STRICT_DOMAIN_REGEX.test(cleanedLine)) {
        whitelistDomainSet.add(cleanedLine.toLowerCase());
      }
      continue;
    }

    // Non-whitelist (block regex / wildcard)
    if (line.startsWith("/") && line.endsWith("/") && line.length > 2) {
      const regexPattern = line.slice(1, -1);
      if (isAcceptableSlashRegex(regexPattern)) {
        blockRegexSet.add(`any(dns.domains[*] matches "${regexPattern}")`);
      }
    } else if (isValidWildcard(line)) {
      const hasDoublePipe = line.startsWith("||");
      try {
        const regexPattern = convertWildcardToRegex(line, hasDoublePipe);
        new RegExp(regexPattern);
        blockRegexSet.add(`any(dns.domains[*] matches "${regexPattern}")`);
      } catch {
        invalidRegexLines.push(line);
      }
    }
  }

  return {
    blockRegexExpressions: Array.from(blockRegexSet).sort(),
    whitelistDomains: Array.from(whitelistDomainSet).sort(),
    whitelistRegexExpressions: Array.from(whitelistRegexSet).sort(),
    invalidRegexLines,
  };
}

export function isStrictDomain(domain: string): boolean {
  return STRICT_DOMAIN_REGEX.test(domain);
}
