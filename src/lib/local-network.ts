/**
 * Android 17+ keeps an app from reaching other devices of the local network (the PC it syncs with) until the person
 * allows it (`LocalNetwork` in MainActivity.kt). Elsewhere there is no such bridge and nothing is needed.
 */
type Bridge = { granted(): boolean; ask(): void };

const bridge = () => (window as { AlbaroLocalNetwork?: Bridge }).AlbaroLocalNetwork;

export const localNetworkGranted = (): boolean => bridge()?.granted() ?? true;

/** Shows the system's question (nothing if it was already answered with «don't ask again»: the settings are the way). */
export const askLocalNetwork = (): void => bridge()?.ask();
