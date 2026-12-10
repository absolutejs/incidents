import { describe, expect, test } from "bun:test";
import { Type } from "typebox";
import { manifest } from "../src/manifest";

describe("manifest schemas", () => {
  test("settings are a typebox 1.x object schema", () => {
    expect(Type.IsObject(manifest.settings)).toBe(true);
  });

  test("every tool input is a typebox 1.x object or union schema", () => {
    for (const [name, tool] of Object.entries(manifest.tools ?? {})) {
      expect({
        name,
        typebox: Type.IsObject(tool.input) || Type.IsUnion(tool.input),
      }).toEqual({ name, typebox: true });
    }
  });
});
