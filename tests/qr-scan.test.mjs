// The barcode plugin rejects with an object, not a string: cancelling must not show «[object Object]».
import { test } from "node:test";
import assert from "node:assert/strict";
import { scanErrorText } from "../src/lib/qr-scan.ts";

test("a rejection object gives its message, so «cancelled» can be recognised", () => {
  assert.equal(scanErrorText({ message: "cancelled" }), "cancelled");
});

test("strings and errors still give their text", () => {
  assert.equal(scanErrorText("cancelled"), "cancelled");
  assert.equal(scanErrorText(new Error("no camera")), "no camera");
});
