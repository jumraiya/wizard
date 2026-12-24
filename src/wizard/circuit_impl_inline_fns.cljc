(ns wizard.circuit-impl-inline-fns
  (:require [wizard.zset :as z]
            [wizard.circuit.state]
            [caudex.utils :as c.utils]
            [org.replikativ.persistent-sorted-set :as sset]))

(defn integrate [state tx op-id input-1 join-zset]
  (wizard.circuit.state/add state tx op-id
                            (persistent!
                             (reduce
                              (fn [ss row]
                                (let [cur (z/at ss (z/->ZSetVecEntry (:tuple row) :*))]
                                  (if (and cur (not= (:wt row) (:wt cur)))
                                    (disj! ss cur)
                                    (conj! ss row))))
                              (transient join-zset)
                              (wizard.circuit.state/getv state tx input-1)))))

(defn join [state tx other-id integrated-id replace-map key-len join-zset flipped?]
  (reduce
   (fn [output delta-row]
     (let [lookup-key (mapv #(if (contains? replace-map %)
                               (nth (:tuple delta-row) (get replace-map %))
                               :*)
                            (range key-len))]
       (into output
             (reduce
              (fn [new-rows join-row]
                (conj new-rows
                      (if flipped?
                        (z/join-entry delta-row join-row)
                        (z/join-entry join-row delta-row))))
              []
              (wizard.circuit.state/slice state tx integrated-id lookup-key)))))
   join-zset
   (wizard.circuit.state/getv state tx other-id)))

(defn aggregate [state tx op-id aggregate-def input-1 input-2]
  (let [new-agg (into (sset/sorted-set)
                      (comp
                       (map :tuple)
                       (c.utils/aggregate-zset aggregate-def)
                       (map #(z/->ZSetVecEntry % true)))
                      (wizard.circuit.state/getv state tx input-1))
        prev-agg (into (sset/sorted-set)
                       (comp
                        (map :tuple)
                        (c.utils/aggregate-zset aggregate-def)
                        (map #(z/->ZSetVecEntry % true)))
                       (wizard.circuit.state/getv state tx input-2))]
    (wizard.circuit.state/put state tx op-id
                              (-> (sset/sorted-set)
                                  (into
                                   (comp
                                    (remove #(sset/lookup new-agg %))
                                    (map #(z/->ZSetVecEntry (:tuple %) false)))
                                   prev-agg)
                                  (into
                                   (remove #(sset/lookup prev-agg %))
                                   new-agg)))))
