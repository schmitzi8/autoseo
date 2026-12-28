import { describe, expect, it, vi } from "vitest";
import { isSameOrigin } from "./request";

vi.mock("@/server/env", () => ({ env: { appUrl: "https://seo.example.com" } }));

const post = (headers: Record<string, string>) => new Request("http://app:3000/api/x", { method: "POST", headers });

describe("isSameOrigin", () => {
  it("accepts the app's own origin", () => {
    expect(isSameOrigin(post({ origin: "https://seo.example.com" }))).toBe(true);
    expect(isSameOrigin(post({ origin: "https://alias.example.com", host: "alias.example.com" }))).toBe(true);
  });

  it("rejects the same host over another protocol", () => {
    expect(isSameOrigin(post({ origin: "http://seo.example.com" }))).toBe(false);
    expect(isSameOrigin(post({ origin: "http://alias.example.com", "x-forwarded-host": "alias.example.com" }))).toBe(false);
  });

  it("rejects other hosts", () => {
    expect(isSameOrigin(post({ origin: "https://evil.example", host: "seo.example.com" }))).toBe(false);
  });
});
