;; Called with a pre-resolved classpath. Never resolves or installs dependencies.
(require '[clojure.edn :as edn]
         '[knossos.competition :as competition]
         '[knossos.model :as model])

(defn check [i {:keys [initial events]}]
  (let [result (competition/analysis (model/cas-register initial) events)
        valid (:valid? result)]
    (when-not (boolean? valid)
      (throw (ex-info "Missing or inconclusive Knossos verdict" {:index i})))
    (when-not valid
      (binding [*out* *err*]
        (prn {:index i :witness (select-keys result [:op :previous-ok :final-paths])})))
    (println "KNOSSOS" i (if valid "PASS" "REJECT"))
    (flush)))

(try
  (let [cases (edn/read-string (slurp (first *command-line-args*) :encoding "UTF-8"))]
    (when-not (and (= "1.12.4" (clojure-version)) (vector? cases) (seq cases))
      (throw (ex-info "Unexpected runtime or missing cases" {})))
    (doseq [[i history] (map-indexed vector cases)]
      (check i history)))
  (finally (shutdown-agents)))
