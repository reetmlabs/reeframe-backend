### Fixed

- After the host gets a new address, for example when its container moves to another network, the control channel to the Coordinator recovers within about 3 seconds instead of 45. The backend checks its route to the Coordinator every second. When it changes, the channel must answer a ping within 2 seconds, or the backend reconnects at once. A channel that QUIC moved to the new address answers and stays up, so WebRTC sessions opened through the Coordinator keep running and can restart ICE.
