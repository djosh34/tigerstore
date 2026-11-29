package wl

func fetchMeasureRouting(n *node) bool { return false }
func fetchMeasureOwned(n *node) int64  { return n.st.fetchedBytes }
