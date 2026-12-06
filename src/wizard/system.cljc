(ns wizard.system
  (:require
   [clojure.set :as set]
   [wizard.circuit.state :as c.state]
   [datascript.core :as ds]
   #?(:clj [datomic.api :as d])
   #?(:clj [clojure.edn :as edn])
   #?(:clj [clojure.java.io :as io])
   [wizard.data-source :as d.src])
  #?(:clj
     (:import [java.io PushbackReader])))

(defn- process-tx
  [tx-data circuits subscriptions]
  (let [change-sets (into {}
                          (map
                           (fn [[id {:keys [circuit state]}]]
                             (let [output (if (some? state)
                                            (circuit state tx-data)
                                            (circuit tx-data))]
                               (when (seq output)
                                 [id output])))
                           circuits))]
    (reduce
     (fn [{tx :new-tx views :new-views-fired trace :trace} [id circuit-output]]
       (let [[new-tx trace]
             (when (seq circuit-output)
               (reduce
                (fn [[tx trace] [proc-id proc-fn]]
                  (let [output (proc-fn {:circuit-id id :delta circuit-output})]
                    [(into tx output)
                     (if (seq output)
                       (assoc-in trace [:processor-outputs id proc-id] output)
                       trace)]))
                [[] trace]
                (get subscriptions id)))]
         {:new-tx (into tx new-tx)
          :new-views-fired (if (seq new-tx)
                             (conj views id)
                             views)
          :trace trace}))
     {:new-tx [] :new-views-fired #{} :trace {:circuit-outputs change-sets}}
     change-sets)))

(defn- with-datoms->tx-data [datoms tempids]
  (let [rev-tempids (into {} (map #(vector (val %) (key %))) tempids)]
    (into []
          (comp
           (remove #(= (nth % 0) (nth % 3)))
           (map #(vector
                  (case (nth % 4)
                    true :db/add
                    false :db/retract)
                  (nth % 0)
                  (nth % 1)
                  (nth % 2)))
           (map #(update % 0 (fn [e] (or (some-> (get rev-tempids e) str) e)))))
          datoms)))

(defn- transact* [tx data-source circuits subscriptions]
  (loop [db (d.src/get-db data-source) tx tx total-tx [] views-fired #{} tx-trace {:iterations []} temp-ids {}]
    (let [{:keys [tx-data db-after tempids]} (d.src/with data-source db tx)
          {:keys [new-tx new-views-fired trace]} (process-tx tx-data circuits subscriptions)
          already-fired (set/intersection views-fired new-views-fired)
          tx-trace (cond-> tx-trace
                     (nil? (:input-tx trace)) (assoc :input-tx tx)
                     :always (update :iterations conj trace))
          temp-ids (into temp-ids tempids)
          total-tx (into total-tx tx-data)
          views-fired (into views-fired new-views-fired)]
      #_(when (seq already-fired)
          (throw (ex-info "Processor fired more than once!" {:processors already-fired})))
      (if (seq new-tx)
        (recur db-after
               new-tx
               total-tx
               views-fired
               tx-trace
               temp-ids)
        (let [final-tx (with-datoms->tx-data total-tx temp-ids)]
         {:tx final-tx :trace (assoc tx-trace :output-tx final-tx)})))))



(defprotocol WizardSystem
  (transact [this tx-data]))


(defprotocol TraceStore
  (save-trace [this tx-id trace])
  (get-trace [this tx-id]))

(extend-type clojure.lang.Atom
  TraceStore
  (save-trace [this tx-id trace]
    (swap! this assoc tx-id trace))
  (get-trace [this tx-id]
    (get @this tx-id)))

#?(:clj
   (defrecord FileTraceStore [file-name]
     TraceStore
     (save-trace [_ tx-id trace]
       (let [f (io/file file-name)]
         (io/make-parents f)
         (when-not (.exists f)
           (.createNewFile f))
         (let [new-trace (with-open [rdr (PushbackReader. (io/reader file-name))]
                           (let [trace-map (if (zero? (.length f))
                                             {}
                                             (edn/read rdr))]
                             (assoc trace-map tx-id trace)))]
           (spit file-name new-trace))))
     (get-trace [_ tx-id]
       (with-open [rdr (io/reader file-name)]
         (let [trace-map (edn/read rdr)]
           (get trace-map tx-id))))))



(defrecord SimpleSystem [config data-source trace-store]
  WizardSystem
  (transact [_ tx-data]
    (doseq [[_ {:keys [state]}] (:circuits config)]
      (c.state/start-checkpoint! state))
    (try
      (let [{:keys [tx trace]} (transact* tx-data data-source (:circuits config) (:subscriptions config))
            {:keys [tx-id] :as tx-data} (d.src/transact data-source tx)]
        (when (and trace-store tx-id)
          (save-trace trace-store tx-id trace))
        tx-data)
      (catch #?(:clj Exception :cljs js/Error) e
        (prn "rolling back circuits")
        (doseq [[_ {:keys [state]}] (:circuits config)]
          (c.state/rollback-to-checkpoint! state))
        (prn "rolled back")
        (throw e))
      (finally
        (doseq [[_ {:keys [state]}] (:circuits config)]
          (c.state/stop-checkpoint! state)
          (c.state/cleanup-checkpoint! state))))))


(comment
  (def uri "datomic:mem://mbrainz-1968-1973")
  (d/delete-database uri)
  (d/create-database uri)
  (def conn (d/connect uri))
  (def datomic-source (d.src/datomic-source conn))

  (def trace-store (atom {}))
  (def file-trace-store (->FileTraceStore "/tmp/trace.edn"))
  (def engine (->SimpleSystem {} datomic-source file-trace-store))
  (transact engine [{:db/ident :movie/title
                     :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one
                     :db/doc "The title of the movie"}])

  (def ds-conn (ds/create-conn {}))
  (def datascript-source (d.src/datascript-source ds-conn))
  (def ds-engine (->SimpleSystem {} datascript-source trace-store))
  (transact engine [{:db/ident :movie/title
                     :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one
                     :db/doc "The title of the movie"}])

  
  @trace-store)
