-- Seeded from root listurl.txt
INSERT OR IGNORE INTO sources (url, enabled) VALUES
  ('https://raw.githubusercontent.com/bigdargon/hostsVN/master/option/hosts-VN', 1),
  ('https://adguardteam.github.io/AdGuardSDNSFilter/Filters/filter.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/popupads-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/native.xiaomi-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/native.oppo-realme-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/native.vivo-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/native.winoffice-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/native.huawei-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/native.amazon-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/native.apple-onlydomains.txt', 1),
  ('https://gitlab.com/hagezi/mirror/-/raw/main/dns-blocklists/wildcard/light-onlydomains.txt', 1),
  ('https://example.com/blockads/allow.txt', 1),
  ('https://example.com/blockads/block.txt', 1),
  ('https://raw.githubusercontent.com/ZingyAwesome/easylists-for-pihole/refs/heads/master/language/chinese.txt', 1);
