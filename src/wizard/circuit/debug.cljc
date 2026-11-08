(ns wizard.circuit.debug
  (:require
   [caudex.dbsp :as dbsp]
   [caudex.circuit :as c]
   [caudex.impl.circuit :as c.impl]
   #?(:clj [clojure.data.json :as json])
   [caudex.graph :as g]
   [wizard.circuit.state :as state]
   #?(:clj [wizard.lmdb.circuit-state :as l.state])
   #?(:clj [wizard.rocksdb.circuit-state :as r.state])
   [wizard.circuit-impl-inline :as impl-inline]
   [caudex.utils :as utils]
   [wizard.views :as v]
   [wizard.zset :as zs]
   [org.replikativ.persistent-sorted-set :as sset])
  #?(:clj (:import [wizard.circuit.state OpStateRef])))

(defn- init-debug-data [circuit]
  (let [id #(str (if (record? %) (dbsp/-get-id %) %))
        label #(str (if (record? %)
                      (str (dbsp/-get-id %)
                           " "
                           (dbsp/-get-output-type %))
                      %))
        nodes (mapv #(hash-map "id" (id %)
                               "label" (label %))
                    (g/nodes circuit))
        edges (mapv #(hash-map "from" (-> % :src id)
                               "to" (-> % :dest id))
                    (g/edges circuit))
        order (utils/topsort-circuit circuit)
        root (utils/get-root-node circuit)
        last-op (last order)
        data (reduce
              (fn [g [idx {:keys [src dest] :as e}]]
                (let [arg-idx (g/attr circuit e :arg)]
                  (-> g
                      (assoc-in [:streams idx] [])
                      (update :op-stream-map
                              (fn [m]
                                (-> m
                                    (update-in [(dbsp/-get-id src) :outputs]
                                               #(conj (or % []) idx))
                                    (update-in [(dbsp/-get-id dest) :inputs]
                                               #(assoc (or % (sorted-map)) arg-idx idx))))))))
              {:t 0
               :streams {-1 [] -2 []}
               :op-stream-map {(dbsp/-get-id root) {:inputs (sorted-map 0 -1) :outputs []}
                               (dbsp/-get-id last-op) {:outputs [-2]}}}
              (eduction
               (map-indexed vector)
               (g/edges circuit)))]
    (assoc data :nodes nodes :edges edges)))

(defn- zv->vec [zv]
  (cond (instance? wizard.zset.ZSetVecEntry zv)
    (when (seq (:tuple zv))
      (conj (:tuple zv) (:wt zv)))
    :else zv))

(defn- update-debug-data [data outputs]
  (run!
   (fn [[op-id op-output]]
     (let [op-output (mapv zv->vec op-output) 
           output-streams (get-in @data [:op-stream-map op-id :outputs])]
       (swap! data update :streams
              #(reduce
                (fn [streams stream-id]
                  (update streams stream-id conj op-output))
                %
                output-streams))))
   outputs)
  (swap! data update :t inc))

(defn- dump-debug-data [debug-data]
  #?(:clj (spit "circuit_data.json" (json/write-str @debug-data))
     :cljs (let [json-str (.stringify js/JSON (clj->js @debug-data) nil 2)
                 blob (js/Blob. #js [json-str] #js {:type "application/json"})
                 url (.createObjectURL js/URL blob)
                 link (.createElement js/document "a")]
             (set! (.-href link) url)
             (set! (.-download link) "circuit_data.json")
             (.click link)
             (.revokeObjectURL js/URL url))))

(defn dump-circuit [circuit]
  (dump-debug-data (atom (init-debug-data circuit))))


(defn compare-states [circuit c-state caudex-impl inline-impl transactions]
  (let [debug-data (atom (init-debug-data circuit))
        ops-order (utils/topsort-circuit circuit)]
    (reduce
     (fn [[caudex-impl c-state] tx]
       (prn "tx" tx)
       (let [caudex-impl (c.impl/step caudex-impl tx)
             res (inline-impl c-state tx)
             recode-stream-data (fn [data]
                                  (into
                                   {}
                                   (comp
                                    (map zv->vec)
                                    (filter some?)
                                    (map #(vector (-> % butlast vec) (last %))))
                                   data))
             _ (update-debug-data debug-data
                                  (into {}
                                        (map #(let [op-id (dbsp/-get-id %)]
                                                [op-id (state/getv c-state op-id)]))
                                        ops-order))]
         (prn "inline res" res "caudex res" (caudex.impl.circuit/get-last-output caudex-impl))
         (prn "view" (state/get-view c-state))
                                        ;(clojure.pprint/pprint (caudex.impl.circuit/get-last-output caudex-impl))
         (doseq [op ops-order]
           (let [ref-output-stream (first (get-in caudex-impl [:op-stream-map (dbsp/-get-id op) :outputs]))
                 ref-data (last (get (:streams caudex-impl) ref-output-stream))
                 op-data (state/getv c-state (dbsp/-get-id op))
                 #_(state/getv c-state (dbsp/-get-id op))
                 stream-data (recode-stream-data
                              op-data
                              #_(if #?(:clj (instance? OpStateRef op-data)
                                       :cljs (instance? state/OpStateRef op-data))
                                  (state/getv c-state (:ref-op-id op-data))
                                  op-data))]
                                        ;(prn (dbsp/-get-id op) stream-data)
             (dump-debug-data debug-data)
             (caudex.utils/circuit->map (assoc caudex-impl :circuit circuit))
                                        ;(throw (Exception. "asd"))
             (when (not= stream-data ref-data)
               (throw
                (ex-info
                 (str "mismatch in " (dbsp/-get-id op) " " stream-data " " ref-data)
                 {:tx tx})))))
         [caudex-impl c-state]
         #_[caudex-impl c-state]))
     [caudex-impl c-state]
     transactions)))

(comment
  (def circuit
    (c/build-circuit
     '[:find ?a-group ?a-m ?a-o ?a ?a-val ?seq ?p ?p-name ?p-type ?p-val-long ?p-val-string ?p-val-double ?p-parent
       :in $ %
       :where
       [?s :ui.selected/slot ?slot]
       [?r :ui.ring/slots ?slot]
       [?r :ui.ring/seq ?seq]
       [?seq :seq/action-groups ?a-group]
       [?a-group :action-group/measure ?a-m]
       [?a-group :action-group/offset ?a-o]
       (measure-within-display-range ?a-m)
       (or-join [?a-group ?a-m ?a-o ?seq ?a ?a-val ?p ?p-parent ?p-type ?p-name ?p-val-long ?p-val-string ?p-val-double]
                (and
                 [?a :action/seq ?seq]
                 [?a :action/value ?a-val]
                 [?a :action/measure ?a-m]
                 [?a :action/offset ?a-o]
                 ;(action-with-parent ?a ?seq ?p ?p-parent ?p-type ?p-name ?p-val-long ?p-val-string ?p-val-double ?a-group)
                 [(ground -1) ?p]
                 [(ground :none) ?p-parent]
                 [(ground :none) ?p-type]
                 [(ground "") ?p-name]
                 [(ground -1) ?p-val-long]
                 [(ground "") ?p-val-string]
                 [(ground -1) ?p-val-double])
                (and
                 (not-join [?seq ?a-m ?a-o]
                           [?ac :action/seq ?seq]
                           [?ac :action/measure ?a-m]
                           [?ac :action/offset ?a-o])
                 [(ground ?a-group) ?a-group]
                 [(ground ?seq) ?seq]
                 [(ground ?a-m) ?a-m]
                 [(ground ?a-o) ?a-o]
                 [(ground -1) ?a]
                 [(ground "") ?a-val]
                 [(ground -1) ?p]
                 [(ground :none) ?p-parent]
                 [(ground :none) ?p-type]
                 [(ground "") ?p-name]
                 [(ground -1) ?p-val-long]
                 [(ground "") ?p-val-string]
                 [(ground -1) ?p-val-double]))]
     '[[(param-val ?p ?p-type ?p-val-long ?p-val-string ?p-val-double)
        [?p :param/type ?p-type]
        (or-join [?p ?p-type ?p-val-long ?p-val-string ?p-val-double]
                 (and
                  [(= ?p-type :long)]
                  [?p :param/long-val ?p-val-long]
                  [(ground "") ?p-val-string]
                  [(ground 0.0) ?p-val-double])
                 (and
                  [(= ?p-type :string)]
                  [?p :param/string-val ?p-val-string]
                  [(ground 0) ?p-val-long]
                  [(ground 0.0) ?p-val-double])
                 (and
                  [(= ?p-type :double)]
                  [?p :param/double-val ?p-val-double]
                  [(ground 0) ?p-val-long]
                  [(ground "") ?p-val-string]))]
       [(action-with-parent ?a ?seq ?p ?p-parent ?p-type ?p-name ?p-val-long ?p-val-string ?p-val-double ?a-group)
        (or-join [?seq ?a ?p ?p-parent ?p-type ?p-name ?p-val-long ?p-val-string ?p-val-double ?a-group]
                 (and
                  [?a :action/params ?p]
                  [?p :param/name ?p-name]
                  [(ground :action) ?p-parent]
                  (param-val ?p ?p-type ?p-val-long ?p-val-string ?p-val-double))
                 (and
                  [?a-group :action-group/params ?p]
                  [?p :param/name ?p-name]
                  [(ground :action-group) ?p-parent]
                  (not-join [?a ?p-name]
                            [?some :param/name ?p-name]
                            [?a :action/params ?some])
                  (param-val ?p ?p-type ?p-val-long ?p-val-string ?p-val-double))
                 (and
                  [?seq :seq/params ?p]
                  [?p :param/name ?p-name]
                  [(ground :seq) ?p-parent]
                  (not-join [?a ?a-group ?p-name]
                            (or-join [?a ?a-group ?p-name]
                                     (and
                                      [?a-group :action-group/params ?some]
                                      [?some :param/name ?p-name])
                                     (and
                                      [?a :action/params ?some]
                                      [?some :param/name ?p-name])))
                  (param-val ?p ?p-type ?p-val-long ?p-val-string ?p-val-double))
                 (and
                  (not-join [?a ?seq ?a-group]
                            (or-join [?a ?seq ?a-group]
                                     [?a-group :action-group/params ?p]
                                     [?a :action/params ?p]
                                     [?seq :seq/params ?p]))
                  [(ground -1) ?p]
                  [(ground "") ?p-name]
                  [(ground :none) ?p-type]
                  [(ground :none) ?p-parent]
                  [(ground -1) ?p-val-long]
                  [(ground "") ?p-val-string]
                  [(ground 0.0) ?p-val-double]))]
       [(measure-within-display-range ?m)
        [?pl :db/ident :player]
        [?pl :player/current-pos ?cur-pos]
        [(first ?cur-pos) ?cur-measure]
        [?pl :player/display-len ?display-len]
        [(first ?display-len) ?display-m]
        [(+ ?display-m ?cur-measure 1) ?limit-m]
        [(>= ?m ?cur-measure)]
        [(< ?m ?limit-m)]]
       [(player-state ?p ?p-div ?p-len)
        [?p :player/div ?p-div]
        [?p :player/len ?p-len]]]))

  (def c-state (state/atom-state circuit))
  (state/get-view c-state)
  ;; (spit "/tmp/circ.edn" (utils/circuit->edn circuit))
  ;; (def circuit (utils/edn->circuit (slurp "/tmp/circ.edn")))
  (def tx-data
    [[[1 :db/ident :player 536870913 true]
      [1 :player/current-pos [0 0] 536870913 true]
      [1 :player/display-len [1 0] 536870913 true]
      [1 :player/div 3 536870914 true]
      [1 :player/len [1 0] 536870913 true]
      [2 :db/ident :ui/selected 536870913 true]
      [2 :ui.selected/seq 3 536870914 true]
      [2 :ui.selected/slot 9 536870916 true]
      [3 :seq/action-groups 5 536870914 true]
      [3 :seq/action-groups 6 536870914 true]
      [3 :seq/action-groups 7 536870914 true]
      [3 :seq/actions 11 536870915 true]
      [3 :seq/active true 536870914 true]
      [3 :seq/div 3 536870914 true]
      [3 :seq/len [1 0] 536870914 true]
      [3 :seq/name "test-2" 536870914 true]
      [3 :seq/ui-ring 4 536870914 true]
      [4 :ui.ring/num 2 536870914 true]
      [4 :ui.ring/seq 3 536870914 true]
      [4 :ui.ring/slots 8 536870914 true]
      [4 :ui.ring/slots 9 536870914 true]
      [4 :ui.ring/slots 10 536870914 true]
      [5 :action-group/measure 0 536870914 true]
      [5 :action-group/offset 0 536870914 true]
      [6 :action-group/measure 0 536870914 true]
      [6 :action-group/offset 1 536870914 true]
      [7 :action-group/measure 0 536870914 true]
      [7 :action-group/offset 2 536870914 true]
      [8 :ui.slot/measure 0 536870914 true]
      [8 :ui.slot/offset 0 536870914 true]
      [8 :ui.slot/ring 4 536870914 true]
      [9 :ui.slot/measure 0 536870914 true]
      [9 :ui.slot/offset 1 536870914 true]
      [9 :ui.slot/ring 4 536870914 true]
      [10 :ui.slot/measure 0 536870914 true]
      [10 :ui.slot/offset 2 536870914 true]
      [10 :ui.slot/ring 4 536870914 true]
      [11 :action/measure 0 536870915 true]
      [11 :action/offset 1 536870915 true]
      [11 :action/params 12 536870915 true]
      [11 :action/params 13 536870915 true]
      [11 :action/params 14 536870915 true]
      [11 :action/seq 3 536870915 true]
      [11 :action/value "A5" 536870915 true]
      [12 :param/name "interpreter" 536870915 true]
      [12 :param/name+parent [11 "interpreter"] 536870915 true]
      [12 :param/parent 11 536870915 true]
      [12 :param/string-val "note" 536870915 true]
      [12 :param/type :string 536870915 true]
      [12 :param/value "interpreter-val" 536870915 true]
      [13 :param/name "synth" 536870915 true]
      [13 :param/name+parent [11 "synth"] 536870915 true]
      [13 :param/parent 11 536870915 true]
      [13 :param/string-val "sin" 536870915 true]
      [13 :param/type :string 536870915 true]
      [13 :param/value "synth-val" 536870915 true]
      [14 :param/double-val 0.4 536870915 true]
      [14 :param/name "amp" 536870915 true]
      [14 :param/name+parent [11 "amp"] 536870915 true]
      [14 :param/parent 11 536870915 true]
      [14 :param/type :double 536870915 true]
      [14 :param/value "amp-val" 536870915 true]]])
  (let [caudex-impl (c.impl/reify-circuit circuit)
        inline-impl (impl-inline/reify-circuit wizard.circuit.debug/circuit)
        ;; caudex-impl (c.impl/reify-circuit (:circuit tes))
        ;; inline-impl (:circuit-fn tes)
        ;; c-state (state/atom-state (:circuit tes))
        ;; c-state (r.state/rocksdb-state "/tmp/rocksdb" circuit {:debug? true})
        c-state (state/atom-state circuit)]
    (compare-states circuit c-state caudex-impl inline-impl tx-data)
    #_(compare-states (:circuit tes) c-state caudex-impl inline-impl transactions))

  (require '[datomic.api :as d])
  (d/create-database "datomic:mem://hello")
  (def conn (d/connect "datomic:mem://hello"))

  (def conn (d/create-conn))
  (doseq [t tx-data]
    (d/transact conn (mapv #(into [:db/add] (take 3 %)) t)))

  (def op (some #(when (= 'input-17094 (dbsp/-get-id %)) %) (g/nodes circuit)))

  (def zs (into (sset/sorted-set-by (wizard.zset/mk-comparator [1 0 2 3]))
                [[:accessible :player "player" true]
                 [:not-accessible :obj "desc" true]]))
  (sset/slice zs [:* :player :* :*] [:* :player :* :*])
  (def root (.root zs))
  (.len root)
  (.keys root)
  (prn (last (.keys root)))
  (.searchFirst root [:* :player :* :*] (.comparator zs)))
