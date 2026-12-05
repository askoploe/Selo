import { connect } from "./socket.js";

export async function dialOut(config, address, port) {
  return connect({ hostname: address, port });
}
