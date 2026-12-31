;; Called with a pre-resolved classpath. Never resolves or installs dependencies.
(require '[clojure.edn :as edn]
         '[knossos.competition :as competition]
         '[knossos.model :as model]
         '[knossos.search :as search])

;; A new version is opaque until observed. A subsequent read binds it once.
;; Receipts belong to logical mutations, not to individual transport attempts.
(defrecord Conditional [value version seen receipts]
  knossos.model.Model
  (step [state op]
    (let [[cmd id input expected outcome token] (:value op)
          old (get receipts id)
          signature [cmd input expected]
          success (case cmd
                    "ADD" (nil? value)
                    "CAS" (and (some? value) (some? version) (= version expected))
                    "DELETE" (some? value)
                    "SET" true
                    false)
          invalid #(model/inconsistent (str % " at " (:attempt op)))]
      (cond
        (= cmd "GET")
        (cond
          (not= input value) (invalid "stale value")
          (nil? token) state
          (some? version) (if (= token version) state (invalid "changed version"))
          (contains? seen token) (invalid "reused version")
          :else (assoc state :version token :seen (conj seen token)))
        old (if (and (= signature (first old))
                     (or (= outcome "unknown") (= outcome (second old))))
              state (invalid "inconsistent retry"))
        (not (or (= outcome "unknown") (= success (= outcome "ack"))))
        (invalid "wrong conditional result")
        :else
        (let [next (assoc-in state [:receipts id] [signature (if success "ack" "exists")])]
          (if success (assoc next :value (when-not (= cmd "DELETE") input) :version nil) next))))))

(defn check [i {:keys [initial events conditional]} report-witness?]
  (let [machine (if conditional (->Conditional nil nil #{} {}) (model/cas-register initial))
        result (competition/analysis machine events)
        valid (:valid? result)]
    (when-not (boolean? valid)
      (throw (ex-info "Missing or inconclusive Knossos verdict" {:index i})))
    (when (and report-witness? (not valid))
      (binding [*out* *err*]
        (prn {:index i :witness (select-keys result [:op :previous-ok :final-paths])})))
    (println "KNOSSOS" i (if valid "PASS" "REJECT"))
    (flush)))

(defn run-checks []
  (when-not (= "1.12.4" (clojure-version))
    (throw (ex-info "Unexpected Clojure runtime" {})))
  (if (= ["--stream"] (vec *command-line-args*))
    (loop [i 0]
      (when-let [line (read-line)]
        (let [history (edn/read-string line)]
          (when-not (and (= 0 (:initial history)) (seq (:events history)))
            (throw (ex-info "Invalid register request" {:index i})))
          (check i history false))
        (recur (inc i))))
    (let [cases (edn/read-string (slurp (first *command-line-args*) :encoding "UTF-8"))]
      (when-not (and (vector? cases) (seq cases))
        (throw (ex-info "Missing cases" {})))
      (doseq [[i history] (map-indexed vector cases)]
        (check i history true)))))

(try
  ;; This JVM runs checks serially. Knossos 0.3.17 otherwise leaves a progress
  ;; reporter sleeping for five seconds per history. Keep its cleanup callback.
  (with-redefs [search/reporter (fn [_ _] (fn [] nil))]
    (run-checks))
  (finally (shutdown-agents)))
