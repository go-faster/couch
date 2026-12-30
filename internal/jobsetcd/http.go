package jobsetcd

import "net/http"

// Guard checks leadership before serving each request, including requests on
// connections established during an earlier lease.
func (j *Journal) Guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := j.Check(r.Context()); err != nil {
			http.Error(w, "coordinator unavailable", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}
