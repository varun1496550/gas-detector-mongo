const request = require("supertest");
const { app } = require("./server");

describe("Relay Server HTTP API", () => {
  test("GET /health returns status ok", async () => {
    const res = await request(app).get("/health");
    expect(res.status).toBe(200);
    expect(res.body).toEqual({ status: "ok" });
  });
});
